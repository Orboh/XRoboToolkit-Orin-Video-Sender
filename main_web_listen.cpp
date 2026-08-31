// Webcam variant of main_zed_tcp.cpp for the Unity ZEDMINI listen flow:
// same wire protocol (OPEN_CAMERA/CLOSE_CAMERA + 4-byte-BE framed H264),
// but capture is any V4L2 device and encoding is software x264 (x86-friendly).
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <glib-unix.h>
#include <gst/app/gstappsink.h>
#include <gst/gst.h>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "network_helper.hpp"

// Network Protocol Structures
struct CameraRequestData {
  int width;
  int height;
  int fps;
  int bitrate;
  int enableMvHevc;
  int renderMode;
  int port;
  std::string camera;
  std::string ip;

  CameraRequestData()
      : width(0), height(0), fps(0), bitrate(0), enableMvHevc(0), renderMode(0),
        port(0) {}
};

struct NetworkDataProtocol {
  std::string command;
  int length;
  std::vector<uint8_t> data;

  NetworkDataProtocol() : length(0) {}
  NetworkDataProtocol(const std::string &cmd, const std::vector<uint8_t> &d)
      : command(cmd), data(d), length(d.size()) {}
};

// Deserialization functions
class CameraRequestDeserializer {
public:
  static CameraRequestData deserialize(const std::vector<uint8_t> &data) {
    if (data.size() < 10) {
      throw std::invalid_argument("Data is too small for valid camera request");
    }

    size_t offset = 0;

    // Check magic bytes (0xCA, 0xFE)
    if (data[offset] != 0xCA || data[offset + 1] != 0xFE) {
      throw std::invalid_argument("Invalid magic bytes");
    }
    offset += 2;

    // Check protocol version
    uint8_t version = data[offset++];
    if (version != 1) {
      throw std::invalid_argument("Unsupported protocol version");
    }

    CameraRequestData result;

    // Read integer fields (7 * 4 bytes)
    if (offset + 28 > data.size()) {
      throw std::invalid_argument("Data too small for integer fields");
    }

    result.width = readInt32(data, offset);
    result.height = readInt32(data, offset + 4);
    result.fps = readInt32(data, offset + 8);
    result.bitrate = readInt32(data, offset + 12);
    result.enableMvHevc = readInt32(data, offset + 16);
    result.renderMode = readInt32(data, offset + 20);
    result.port = readInt32(data, offset + 24);
    offset += 28;

    // Read strings with compact encoding
    result.camera = readCompactString(data, offset);
    result.ip = readCompactString(data, offset);

    return result;
  }

private:
  static int32_t readInt32(const std::vector<uint8_t> &data, size_t offset) {
    if (offset + 4 > data.size()) {
      throw std::out_of_range("Not enough data to read int32");
    }

    // Little-endian format (matching C# BitConverter default)
    return static_cast<int32_t>((data[offset]) | (data[offset + 1] << 8) |
                                (data[offset + 2] << 16) |
                                (data[offset + 3] << 24));
  }

  static std::string readCompactString(const std::vector<uint8_t> &data,
                                       size_t &offset) {
    if (offset >= data.size()) {
      throw std::out_of_range("Not enough data to read string length");
    }

    uint8_t length = data[offset++];
    if (length == 0) {
      return std::string();
    }

    if (offset + length > data.size()) {
      throw std::out_of_range("Not enough data to read string content");
    }

    std::string result(reinterpret_cast<const char *>(&data[offset]), length);
    offset += length;
    return result;
  }
};

class NetworkDataProtocolDeserializer {
public:
  static NetworkDataProtocol deserialize(const std::vector<uint8_t> &buffer) {
    if (buffer.size() <
        8) { // Minimum: 4 bytes command length + 4 bytes data length
      throw std::invalid_argument("Buffer too small for valid protocol data");
    }

    size_t offset = 0;

    // Read command length
    int32_t commandLength = readInt32(buffer, offset);
    offset += 4;

    if (commandLength < 0 || offset + commandLength > buffer.size()) {
      throw std::invalid_argument("Invalid command length");
    }

    // Read command
    std::string command;
    if (commandLength > 0) {
      command = std::string(reinterpret_cast<const char *>(&buffer[offset]),
                            commandLength);
      // Remove any null terminators
      size_t nullPos = command.find('\0');
      if (nullPos != std::string::npos) {
        command = command.substr(0, nullPos);
      }
    }
    offset += commandLength;

    if (offset + 4 > buffer.size()) {
      throw std::invalid_argument("Buffer too small for data length");
    }

    // Read data length
    int32_t dataLength = readInt32(buffer, offset);
    offset += 4;

    if (dataLength < 0 || offset + dataLength > buffer.size()) {
      throw std::invalid_argument("Invalid data length");
    }

    // Read data
    std::vector<uint8_t> data;
    if (dataLength > 0) {
      data.assign(buffer.begin() + offset,
                  buffer.begin() + offset + dataLength);
    }

    return NetworkDataProtocol(command, data);
  }

private:
  static int32_t readInt32(const std::vector<uint8_t> &data, size_t offset) {
    if (offset + 4 > data.size()) {
      throw std::out_of_range("Not enough data to read int32");
    }

    // Little-endian format
    return static_cast<int32_t>((data[offset]) | (data[offset + 1] << 8) |
                                (data[offset + 2] << 16) |
                                (data[offset + 3] << 24));
  }
};

// Global camera configuration
CameraRequestData current_camera_config;

// Thread-safe global state
std::atomic<bool> stop_requested{false};
std::atomic<bool> streaming_active{false};
std::atomic<bool> encoding_enabled{false};
std::atomic<bool> send_enabled{false};
std::atomic<bool> preview_enabled{false};

// Thread management
std::unique_ptr<std::thread> listen_thread;
std::unique_ptr<std::thread> streaming_thread;
std::mutex config_mutex;
std::condition_variable streaming_cv;
std::mutex streaming_mutex;

// Network components
std::unique_ptr<TCPClient> sender_ptr;
std::unique_ptr<TCPServer> server_ptr;
std::string send_to_server = "";
int send_to_port = 0;
std::string capture_device = "/dev/video0";
bool sbs_input = false; // capture device already delivers side-by-side stereo
bool nvenc_enabled = false; // Jetson NVENC (nvv4l2h264enc) instead of x264

// Backpressure drain. Latency lives in the TCP path's FIFO queues (send
// buffer -> Wi-Fi -> receiver buffer -> decoder); TCP never discards accepted
// bytes and the headset decodes every frame at the production rate, so a
// transient stall becomes a PERMANENT latency offset (only a re-listen used
// to clear it). Fix: watch the socket's unacked backlog (SIOCOUTQ); above the
// high mark stop sending so the receiver can drain, then resume from a forced
// IDR once below the low mark. The operator sees a sub-second freeze instead
// of a permanent lag. Defaults: at 4Mbps, 192KB is ~400ms of video.
int outq_high_kb = 192; // enter drain above this backlog (0 disables)
int outq_low_kb = 32;   // resume (at an IDR) below this backlog
static bool drain_active = false;
static bool drain_idr_requested = false;
static long drain_skipped = 0;
static int drain_min_outq = 0;
static std::chrono::steady_clock::time_point drain_started;
static std::chrono::steady_clock::time_point drain_last_progress;

bool initialize_sender() {
  int retry = 10;
  while (retry > 0 && !sender_ptr && !stop_requested.load()) {
    try {
      sender_ptr = std::unique_ptr<TCPClient>(
          new TCPClient(send_to_server, send_to_port));
      std::cout << "Attempting to connect to " << send_to_server << ":"
                << send_to_port << std::endl;
      sender_ptr->connect();
      return true;
    } catch (const TCPException &e) {
      std::cerr << "Failed to connect to server: " << e.what() << std::endl;
      sender_ptr = nullptr;
    }
    // Sleep for 1 second
    std::this_thread::sleep_for(std::chrono::seconds(1));
    retry--;
  }
  return false;
}

// Template helper for C++11 make_unique replacement
template <typename T, typename... Args>
std::unique_ptr<T> make_unique_helper(Args &&...args) {
  return std::unique_ptr<T>(new T(std::forward<Args>(args)...));
}

// Forward declarations
void handleOpenCamera(const std::vector<uint8_t> &data);
void handleCloseCamera(const std::vector<uint8_t> &data);
void startStreamingThread();
void stopStreamingThread();
void streamingThreadFunction();
void listenThreadFunction(const std::string &listen_address);

void onDataCallback(const std::string &command) {
  // Convert string to binary data for protocol parsing
  std::vector<uint8_t> binaryData(command.begin(), command.end());

  for (size_t i = 0; i < std::min(binaryData.size(), size_t(32)); ++i) {
    std::cout << std::hex << std::setfill('0') << std::setw(2)
              << static_cast<unsigned int>(binaryData[i]) << " ";
  }
  std::cout << std::dec << std::endl;

  // First, extract the actual protocol data from the 4-byte wrapper
  if (binaryData.size() < 4) {
    std::cerr << "Data too small to contain length header" << std::endl;
    return;
  }

  // Read the 4-byte header (big-endian format) to get the actual data length
  uint32_t bodyLength = (static_cast<uint32_t>(binaryData[0]) << 24) |
                        (static_cast<uint32_t>(binaryData[1]) << 16) |
                        (static_cast<uint32_t>(binaryData[2]) << 8) |
                        static_cast<uint32_t>(binaryData[3]);

  if (4 + bodyLength > binaryData.size()) {
    std::cerr << "Data too small for declared body length. Expected: "
              << (4 + bodyLength) << ", got: " << binaryData.size()
              << std::endl;
    return;
  }

  // Extract the actual protocol data (skip the 4-byte header)
  std::vector<uint8_t> protocolData(binaryData.begin() + 4,
                                    binaryData.begin() + 4 + bodyLength);

  for (size_t i = 0; i < std::min(protocolData.size(), size_t(32)); ++i) {
    std::cout << std::hex << std::setfill('0') << std::setw(2)
              << static_cast<unsigned int>(protocolData[i]) << " ";
  }
  std::cout << std::dec << std::endl;

  // Now try to parse as NetworkDataProtocol format (with length prefixes)
  try {
    // Debug: Print first few fields of the protocol data
    if (protocolData.size() >= 8) {
      int32_t cmdLen = (protocolData[0]) | (protocolData[1] << 8) |
                       (protocolData[2] << 16) | (protocolData[3] << 24);
      int32_t dataLenPos = 4 + cmdLen;
      std::cout << "Command length: " << cmdLen << std::endl;
      if (static_cast<size_t>(dataLenPos + 4) <= protocolData.size()) {
        int32_t dataLen = (protocolData[dataLenPos]) |
                          (protocolData[dataLenPos + 1] << 8) |
                          (protocolData[dataLenPos + 2] << 16) |
                          (protocolData[dataLenPos + 3] << 24);
        std::cout << "Data length: " << dataLen << std::endl;
      }
    }

    NetworkDataProtocol protocol =
        NetworkDataProtocolDeserializer::deserialize(protocolData);

    std::cout << "Received protocol command: '" << protocol.command
              << "' (length: " << protocol.command.length() << ")" << std::endl;

    // Handle the protocol commands
    if (protocol.command == "OPEN_CAMERA") {
      handleOpenCamera(protocol.data);
    } else if (protocol.command == "CLOSE_CAMERA") {
      handleCloseCamera(protocol.data);
    } else {
      std::cout << "Unknown protocol command: " << protocol.command
                << std::endl;
    }
    return;
  } catch (const std::exception &e) {
    // If NetworkDataProtocol parsing fails, try simple command format
    std::cout << "Failed to parse as NetworkDataProtocol: " << e.what()
              << std::endl;
  }
}

void onDisconnectCallback() {
  std::cout << "Client disconnected, stopping streaming" << std::endl;
  stopStreamingThread();
}

void listenThreadFunction(const std::string &listen_address) {
  std::cout << "Listen thread started on " << listen_address << std::endl;

  while (!stop_requested.load()) {
    try {
      // Initialize TCPServer
      server_ptr = make_unique_helper<TCPServer>(listen_address);
      server_ptr->setDataCallback(onDataCallback);
      server_ptr->setDisconnectCallback(onDisconnectCallback);
      server_ptr->start();
      std::cout << "TCPServer is listening on " << listen_address << std::endl;

      // Wait for server to stop (client disconnect or error)
      while (!stop_requested.load() && server_ptr) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }

      if (server_ptr) {
        server_ptr->stop();
        server_ptr = nullptr;
      }

      if (!stop_requested.load()) {
        std::cout << "Waiting for new connection..." << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(1));
      }

    } catch (const std::exception &e) {
      std::cerr << "Listen thread error: " << e.what() << std::endl;
      if (!stop_requested.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
      }
    }
  }

  std::cout << "Listen thread stopped" << std::endl;
}

void handle_sigint(int) {
  std::cout << "\nSIGINT received. Stopping all threads..." << std::endl;
  stop_requested.store(true);

  // Stop streaming first
  stopStreamingThread();

  // Stop server
  if (server_ptr) {
    server_ptr->stop();
    server_ptr = nullptr;
  }

  // Wake up any waiting threads
  streaming_cv.notify_all();
}

GstFlowReturn on_new_sample(GstAppSink *sink, gpointer user_data) {
  GstSample *sample = gst_app_sink_pull_sample(sink);
  if (!sample)
    return GST_FLOW_ERROR;

  GstBuffer *buffer = gst_sample_get_buffer(sample);
  GstMapInfo map;
  if (gst_buffer_map(buffer, &map, GST_MAP_READ)) {
    const uint8_t *data = map.data;
    gsize size = map.size;

    if (send_enabled.load() && sender_ptr && sender_ptr->isConnected() &&
        data && size > 0) {
      bool skip = false;
      int outq = outq_high_kb > 0 ? sender_ptr->queuedSendBytes() : -1;
      if (outq >= 0) {
        auto now = std::chrono::steady_clock::now();
        bool keyframe =
            !GST_BUFFER_FLAG_IS_SET(buffer, GST_BUFFER_FLAG_DELTA_UNIT);
        if (!drain_active && outq > outq_high_kb * 1024) {
          drain_active = true;
          drain_idr_requested = false;
          drain_skipped = 0;
          drain_min_outq = outq;
          drain_started = drain_last_progress = now;
          std::cout << "[backpressure] socket backlog " << outq / 1024
                    << "KB > " << outq_high_kb
                    << "KB: pausing frames so the receiver can drain"
                    << std::endl;
        }
        if (drain_active) {
          if (outq < drain_min_outq) {
            drain_min_outq = outq;
            drain_last_progress = now;
          }
          if (outq > outq_low_kb * 1024) {
            skip = true;
            ++drain_skipped;
            // A peer that stopped reading never drains. While skipping we
            // never call send(), so its 3s timeout can't fire — this check
            // replaces it (same outcome as the TCP-error path below).
            if (now - drain_last_progress > std::chrono::seconds(5)) {
              std::cerr << "[backpressure] backlog stuck at " << outq / 1024
                        << "KB for 5s: treating the peer as dead" << std::endl;
              drain_active = false;
              streaming_active.store(false);
            }
          } else {
            // Backlog cleared. Resume on a keyframe only: a P-frame would
            // reference frames the receiver never got (corrupted image).
            if (!drain_idr_requested) {
              gst_element_send_event(
                  GST_ELEMENT(sink),
                  gst_event_new_custom(
                      GST_EVENT_CUSTOM_UPSTREAM,
                      gst_structure_new("GstForceKeyUnit", "running-time",
                                        G_TYPE_UINT64, GST_CLOCK_TIME_NONE,
                                        "all-headers", G_TYPE_BOOLEAN, TRUE,
                                        "count", G_TYPE_UINT, 0u, NULL)));
              drain_idr_requested = true;
            }
            if (keyframe) {
              auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            now - drain_started)
                            .count();
              std::cout << "[backpressure] resumed at IDR after "
                        << drain_skipped << " skipped frames (" << ms << "ms)"
                        << std::endl;
              drain_active = false;
            } else {
              skip = true;
              ++drain_skipped;
            }
          }
        }
      }

      try {
        if (!skip) {
          std::vector<uint8_t> packet(4 + size);
          packet[0] = (size >> 24) & 0xFF;
          packet[1] = (size >> 16) & 0xFF;
          packet[2] = (size >> 8) & 0xFF;
          packet[3] = (size)&0xFF;
          std::copy(data, data + size, packet.begin() + 4);

          sender_ptr->sendData(packet);
        }
      } catch (const TCPException &e) {
        std::cerr << "TCP error in on_new_sample: " << e.what() << std::endl;
        // Don't quit the whole program, just stop streaming
        streaming_active.store(false);
      } catch (const std::exception &e) {
        std::cerr << "Unexpected error in on_new_sample: " << e.what()
                  << std::endl;
        streaming_active.store(false);
      }
    }

    gst_buffer_unmap(buffer, &map);
  }

  if (buffer) {
    GstClockTime timestamp = GST_BUFFER_PTS(buffer);
    // std::cout << "Encoded frame at timestamp: "
    //           << GST_TIME_AS_MSECONDS(timestamp) << " ms" << std::endl;
  }

  gst_sample_unref(sample);
  return GST_FLOW_OK;
}

// Handler function implementations
void handleOpenCamera(const std::vector<uint8_t> &data) {
  std::cout << "Handling OPEN_CAMERA command" << std::endl;

  try {
    // Parse the camera configuration data
    CameraRequestData cameraConfig =
        CameraRequestDeserializer::deserialize(data);

    std::cout << "Camera config - Width: " << cameraConfig.width
              << ", Height: " << cameraConfig.height
              << ", FPS: " << cameraConfig.fps
              << ", Bitrate: " << cameraConfig.bitrate
              << ", IP: " << cameraConfig.ip << ", Port: " << cameraConfig.port
              << ", type: " << cameraConfig.camera << std::endl;
    // Accept any camera type: Unity's ZEDMINI source sends "ZED", but this
    // webcam variant serves whatever V4L2 device was given via --device.
    std::cout << "Requested camera type: " << cameraConfig.camera
              << " -> serving V4L2 device " << capture_device << std::endl;

    // Store the camera configuration globally
    {
      std::lock_guard<std::mutex> lock(config_mutex);
      current_camera_config = cameraConfig;
    }

    // Set the global sender connection parameters from config
    send_to_server = cameraConfig.ip;
    send_to_port = cameraConfig.port;

    std::cout << "Updated sender target to " << send_to_server << ":"
              << send_to_port << std::endl;

    // Start the streaming thread which will use the updated config
    startStreamingThread();

  } catch (const std::exception &e) {
    std::cerr << "Failed to parse camera config: " << e.what() << std::endl;
    // Start with default configuration only if we have valid defaults
    if (!send_to_server.empty() && send_to_port > 0) {
      startStreamingThread();
    } else {
      std::cerr
          << "No valid server configuration available, cannot start streaming"
          << std::endl;
    }
  }
}

void handleCloseCamera(const std::vector<uint8_t> &data) {
  std::cout << "Handling CLOSE_CAMERA command" << std::endl;
  stopStreamingThread();
}

void startStreamingThread() {
  std::lock_guard<std::mutex> lock(streaming_mutex);
  if (streaming_thread && streaming_thread->joinable()) {
    std::cout << "Streaming thread already running" << std::endl;
    return;
  }

  streaming_active.store(true);
  streaming_thread = make_unique_helper<std::thread>(streamingThreadFunction);
  std::cout << "Started streaming thread" << std::endl;
}

void stopStreamingThread() {
  std::lock_guard<std::mutex> lock(streaming_mutex);

  streaming_active.store(false);
  encoding_enabled.store(false);
  send_enabled.store(false);

  // Disconnect sender if connected
  if (sender_ptr && sender_ptr->isConnected()) {
    sender_ptr->disconnect();
  }
  sender_ptr = nullptr;

  // Wait for streaming thread to finish
  if (streaming_thread && streaming_thread->joinable()) {
    streaming_cv.notify_all();
    streaming_thread->join();
    streaming_thread = nullptr;
    std::cout << "Stopped streaming thread" << std::endl;
  }
}

// Pipeline configuration functions
std::string buildPipelineString(const CameraRequestData &config,
                                bool preview_enabled) {
  int width = config.width > 0 ? config.width : 2560;
  int height = config.height > 0 ? config.height : 720;
  int fps = config.fps > 0 ? config.fps : 30;
  int kbps = config.bitrate >= 1000 ? config.bitrate / 1000 : 4000;

  // A wide canvas (e.g. ZED side-by-side 2560x720) means the headset splits
  // it into left/right eye halves. A mono webcam must be duplicated into both
  // halves so the operator sees a flat 2D image instead of broken stereo.
  // With --sbs the device itself outputs side-by-side stereo (e.g. ZED via
  // UVC), so the frame passes through at full canvas width unchanged.
  bool duplicate = !sbs_input && (height > 0) && (width * 3 >= height * 8);
  int eye_width = duplicate ? width / 2 : width;

  std::string capture =
      "v4l2src device=" + capture_device + " ! "
      "videoconvert ! videoscale ! videorate ! "
      "video/x-raw,format=I420,width=" + std::to_string(eye_width) +
      ",height=" + std::to_string(height) +
      ",framerate=" + std::to_string(fps) + "/1 ! ";

  // max-buffers=1 drop=true: a stalled TCP send drops stale frames instead of
  // queueing them — latency cannot accumulate (worst case is a brief artifact
  // until the next IDR, 0.5s at 30fps).
  const std::string sink =
      "h264parse config-interval=1 ! "
      "video/x-h264,stream-format=byte-stream,alignment=au ! "
      "appsink name=mysink emit-signals=true sync=false max-buffers=1 drop=true ";

  std::string encode;
  if (nvenc_enabled) {
    // Jetson hardware encoder. bitrate property is in bps (x264enc takes kbps).
    int bps = config.bitrate >= 1000 ? config.bitrate : 4000000;
    // preset-id/tuning-info-id are the JetPack 7 (Thor) way to request
    // low-latency encode; maxperf-enable no longer exists there.
    encode =
        "nvvidconv ! video/x-raw(memory:NVMM),format=I420 ! "
        "nvv4l2h264enc control-rate=1 bitrate=" + std::to_string(bps) +
        " iframeinterval=15 idrinterval=15 insert-sps-pps=true "
        "preset-id=1 tuning-info-id=3 ! " + sink;
  } else {
    encode =
        "x264enc tune=zerolatency speed-preset=ultrafast bitrate=" +
        std::to_string(kbps) + " key-int-max=15 ! " + sink;
  }

  std::string pipeline_str;
  if (duplicate) {
    pipeline_str =
        capture + "tee name=eye "
        "eye. ! queue ! comp.sink_0 "
        "eye. ! queue ! comp.sink_1 "
        // background=black: with a non-16:9 source the aspect-preserving scale
        // leaves side gaps, and compositor's default background paints them as
        // a checkerboard — which gets ENCODED into the stream (seen on PICO
        // with the 640x480 collection composite, 2026-08-28).
        "compositor name=comp background=black sink_0::xpos=0 sink_1::xpos=" +
        std::to_string(eye_width) + " ! "
        "video/x-raw,format=I420,width=" + std::to_string(width) +
        ",height=" + std::to_string(height) + " ! "
        "tee name=t t. ! queue ! " + encode;
  } else {
    pipeline_str = capture + "tee name=t t. ! queue ! " + encode;
  }

  if (preview_enabled) {
    pipeline_str += "t. ! queue ! videoconvert ! autovideosink sync=false ";
  }

  return pipeline_str;
}

int main(int argc, char *argv[]) {
  gst_init(&argc, &argv);
  signal(SIGINT, handle_sigint);

  // Parse command line arguments
  bool preview_enabled_local = false;
  bool listen_enabled = false;
  bool send_enabled_mode = false;
  std::string listen_address = "";

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--preview") {
      preview_enabled_local = true;
    } else if (arg == "--listen" && i + 1 < argc) {
      listen_enabled = true;
      listen_address = argv[++i];
    } else if (arg == "--send") {
      send_enabled_mode = true;
    } else if (arg == "--server" && i + 1 < argc) {
      send_to_server = argv[++i];
    } else if (arg == "--port" && i + 1 < argc) {
      send_to_port = std::stoi(argv[++i]);
    } else if (arg == "--device" && i + 1 < argc) {
      capture_device = argv[++i];
    } else if (arg == "--sbs") {
      sbs_input = true;
    } else if (arg == "--nvenc") {
      nvenc_enabled = true;
    } else if (arg == "--outq-high-kb" && i + 1 < argc) {
      outq_high_kb = std::stoi(argv[++i]);
    } else if (arg == "--outq-low-kb" && i + 1 < argc) {
      outq_low_kb = std::stoi(argv[++i]);
    } else if (arg == "--help") {
      std::cout << "Usage: " << argv[0] << " [options]\n";
      std::cout << "Options:\n";
      std::cout << "  --preview      Enable video preview\n";
      std::cout << "  --listen ADDR  Listen to control commands on address "
                   "(IP:PORT)\n";
      std::cout << "  --send         Send video stream directly to server\n";
      std::cout << "  --server IP    Server IP address\n";
      std::cout << "  --port PORT    Server port\n";
      std::cout << "  --device DEV   V4L2 capture device (default: "
                   "/dev/video0)\n";
      std::cout << "  --sbs          Device outputs side-by-side stereo "
                   "(e.g. ZED via UVC); skip mono duplication\n";
      std::cout << "  --nvenc        Encode with Jetson NVENC "
                   "(nvv4l2h264enc); Jetson only, default is x264\n";
      std::cout << "  --outq-high-kb N  Pause sending when the TCP backlog "
                   "exceeds N KB (default 192, 0 disables)\n";
      std::cout << "  --outq-low-kb N   Resume (from an IDR) when the backlog "
                   "falls below N KB (default 32)\n";
      std::cout << "  --help         Show this help message\n";
      return 0;
    }
  }

  if (!listen_enabled && !send_enabled_mode) {
    std::cerr << "Error: Either --listen or --send option is required"
              << std::endl;
    std::cerr << "Use --help to see usage options" << std::endl;
    return -1;
  }

  if (send_enabled_mode && (send_to_server.empty() || send_to_port == 0)) {
    std::cerr << "Error: --send mode requires both --server and --port options"
              << std::endl;
    std::cerr << "Use --help to see usage options" << std::endl;
    return -1;
  }

  if (send_enabled_mode) {
    std::cout << "Starting direct video streaming to " << send_to_server << ":"
              << send_to_port << "..." << std::endl;

    // Set global preview flag
    preview_enabled.store(preview_enabled_local);

    // Set up default camera configuration for direct streaming
    {
      std::lock_guard<std::mutex> lock(config_mutex);
      current_camera_config.width = 2560;
      current_camera_config.height = 720;
      current_camera_config.fps = 60;
      current_camera_config.bitrate = 4000000;
      current_camera_config.enableMvHevc = 0;
      current_camera_config.renderMode = 0;
      current_camera_config.camera = "ZED";
      current_camera_config.ip = send_to_server;
      current_camera_config.port = send_to_port;
    }

    // Start streaming directly
    startStreamingThread();

    // Main thread waits for termination signal
    std::cout << "Streaming started. Press Ctrl+C to stop." << std::endl;

    while (!stop_requested.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  } else if (listen_enabled) {
    std::cout << "Starting threaded video streaming server..." << std::endl;

    // Set global preview flag
    preview_enabled.store(preview_enabled_local);

    // Start listening thread
    listen_thread =
        make_unique_helper<std::thread>(listenThreadFunction, listen_address);

    // Main thread waits for termination signal
    std::cout << "Server started. Press Ctrl+C to stop." << std::endl;

    while (!stop_requested.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    // Stop listening thread
    if (listen_thread && listen_thread->joinable()) {
      listen_thread->join();
    }
  }

  std::cout << "Shutting down..." << std::endl;

  // Stop streaming thread first
  stopStreamingThread();

  std::cout << "All threads stopped. Exiting." << std::endl;
  return 0;
}

void streamingThreadFunction() {
  std::cout << "Streaming thread started" << std::endl;

  try {
    // Initialize sender
    if (!initialize_sender()) {
      std::cerr << "Failed to initialize sender, streaming thread stopping"
                << std::endl;
      return;
    }

    // Enable streaming flags
    encoding_enabled.store(true);
    send_enabled.store(true);

    // Get camera configuration safely
    CameraRequestData config;
    {
      std::lock_guard<std::mutex> lock(config_mutex);
      config = current_camera_config;
    }

    // Build GStreamer pipeline (defaults are applied inside the builder)
    std::string pipeline_str =
        buildPipelineString(config, preview_enabled.load());
    std::cout << "Pipeline: " << pipeline_str << std::endl;

    // Launch pipeline
    GError *error = nullptr;
    GstElement *pipeline = gst_parse_launch(pipeline_str.c_str(), &error);
    if (!pipeline) {
      std::cerr << "Failed to create pipeline in streaming thread: "
                << error->message << std::endl;
      g_clear_error(&error);
      return;
    }

    // Bind appsink (capture is driven by the pipeline itself via v4l2src)
    GstElement *appsink = gst_bin_get_by_name(GST_BIN(pipeline), "mysink");

    g_signal_connect(appsink, "new-sample", G_CALLBACK(on_new_sample), nullptr);

    // Fresh stream, fresh backpressure state (a re-listen empties the path).
    drain_active = false;
    drain_idr_requested = false;

    gst_element_set_state(pipeline, GST_STATE_PLAYING);

    std::cout << "Starting streaming loop..." << std::endl;
    GstBus *bus = gst_element_get_bus(pipeline);
    while (streaming_active.load() && !stop_requested.load()) {
      GstMessage *msg = gst_bus_timed_pop_filtered(
          bus, 100 * GST_MSECOND,
          (GstMessageType)(GST_MESSAGE_ERROR | GST_MESSAGE_EOS));
      if (msg) {
        if (GST_MESSAGE_TYPE(msg) == GST_MESSAGE_ERROR) {
          GError *err = nullptr;
          gchar *dbg = nullptr;
          gst_message_parse_error(msg, &err, &dbg);
          std::cerr << "Pipeline error: " << (err ? err->message : "unknown")
                    << std::endl;
          g_clear_error(&err);
          g_free(dbg);
        }
        gst_message_unref(msg);
        break;
      }
    }
    gst_object_unref(bus);

    std::cout << "Streaming loop ended, cleaning up..." << std::endl;

    // Clean shutdown
    gst_element_set_state(pipeline, GST_STATE_NULL);
    gst_object_unref(appsink);
    gst_object_unref(pipeline);

  } catch (const std::exception &e) {
    std::cerr << "Streaming thread error: " << e.what() << std::endl;
  }

  std::cout << "Streaming thread finished" << std::endl;
}