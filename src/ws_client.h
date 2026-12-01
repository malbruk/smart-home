// Minimal WebSocket client (RFC 6455) over TLS that looks like a plain byte stream,
// so PubSubClient can speak MQTT over WebSocket ("mqtt" subprotocol).
//
// Why: filtering proxies such as NetFree pass WebSocket (it starts as an HTTP request)
// but hold up plain MQTT on port 8883.
//
// MQTT bytes go out as binary frames; incoming binary/continuation frames are unwrapped
// into one stream. Pings are answered, a close frame ends the connection.
#pragma once

#include <Arduino.h>
#include <Client.h>
#include <WiFiClientSecure.h>
#include <base64.h>

class WsClient : public Client {
 public:
  WsClient(WiFiClientSecure& tls, const char* path) : tls_(tls), path_(path) {}

  // TLS needs the host name (SNI and the Host header), so connecting by IP isn't supported.
  int connect(IPAddress, uint16_t) override { return 0; }

  int connect(const char* host, uint16_t port) override {
    stop();
    if (!tls_.connect(host, port)) return 0;

    uint8_t keyRaw[16];
    for (auto& b : keyRaw) b = (uint8_t)esp_random();
    tls_.printf("GET %s HTTP/1.1\r\nHost: %s:%u\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n"
                "Sec-WebSocket-Protocol: mqtt\r\n\r\n",
                path_, host, port, base64::encode(keyRaw, sizeof(keyRaw)).c_str());

    uint32_t start = millis();
    while (!tls_.available()) {
      if (!tls_.connected() || millis() - start > 10000) {
        Serial.println("WebSocket: no handshake response");
        tls_.stop();
        return 0;
      }
      delay(10);
    }
    String status = tls_.readStringUntil('\n');
    if (status.indexOf(" 101") < 0) {
      status.trim();
      Serial.printf("WebSocket handshake failed: %s\n", status.c_str());
      tls_.stop();
      return 0;
    }
    // Skip the response headers; they end with an empty line.
    while (tls_.connected()) {
      String line = tls_.readStringUntil('\n');
      if (line.length() <= 1) break;
    }
    open_ = true;
    remaining_ = 0;
    return 1;
  }

  size_t write(uint8_t b) override { return write(&b, 1); }

  size_t write(const uint8_t* buf, size_t len) override {
    if (!connected()) return 0;
    return sendFrame(0x2, buf, len) ? len : 0;
  }

  int available() override {
    if (!nextPayload()) return 0;
    return (int)min<uint64_t>(remaining_, (uint64_t)tls_.available());
  }

  int read() override {
    if (!nextPayload() || !tls_.available()) return -1;
    int b = tls_.read();
    if (b >= 0) remaining_--;
    return b;
  }

  int read(uint8_t* buf, size_t size) override {
    size_t n = 0;
    while (n < size) {
      int b = read();
      if (b < 0) break;
      buf[n++] = (uint8_t)b;
    }
    return (int)n;
  }

  int peek() override {
    if (!nextPayload() || !tls_.available()) return -1;
    return tls_.peek();
  }

  void flush() override {}

  void stop() override {
    if (open_ && tls_.connected()) sendFrame(0x8, nullptr, 0);  // close
    open_ = false;
    remaining_ = 0;
    tls_.stop();
  }

  uint8_t connected() override { return open_ && tls_.connected(); }
  operator bool() override { return connected(); }

 private:
  WiFiClientSecure& tls_;
  const char* path_;
  bool open_ = false;
  uint64_t remaining_ = 0;  // payload bytes left in the current data frame

  // Client frames must be masked (RFC 6455 5.3).
  bool sendFrame(uint8_t opcode, const uint8_t* data, size_t len) {
    if (len > 0xFFFF) return false;  // far above PubSubClient's buffer size
    uint8_t hdr[8];
    size_t n = 0;
    hdr[n++] = 0x80 | opcode;  // FIN
    if (len < 126) {
      hdr[n++] = 0x80 | len;
    } else {
      hdr[n++] = 0x80 | 126;
      hdr[n++] = len >> 8;
      hdr[n++] = len & 0xFF;
    }
    uint32_t m = esp_random();
    uint8_t mask[4] = {(uint8_t)(m >> 24), (uint8_t)(m >> 16), (uint8_t)(m >> 8), (uint8_t)m};
    memcpy(hdr + n, mask, 4);
    n += 4;
    if (tls_.write(hdr, n) != n) return false;

    uint8_t chunk[128];
    for (size_t off = 0; off < len;) {
      size_t c = min(len - off, sizeof(chunk));
      for (size_t i = 0; i < c; i++) chunk[i] = data[off + i] ^ mask[(off + i) & 3];
      if (tls_.write(chunk, c) != c) return false;
      off += c;
    }
    return true;
  }

  bool fail(const char* why) {
    Serial.printf("WebSocket: %s, closing\n", why);
    open_ = false;
    remaining_ = 0;
    tls_.stop();
    return false;
  }

  bool readExact(uint8_t* buf, size_t len) { return tls_.readBytes(buf, len) == len; }

  // Reads frame headers until positioned inside a data frame's payload.
  // Returns false if no data is waiting (or the connection ended).
  bool nextPayload() {
    while (remaining_ == 0) {
      if (!open_ || tls_.available() < 2) return false;
      uint8_t h[2];
      if (!readExact(h, 2)) return fail("short frame header");
      uint8_t opcode = h[0] & 0x0F;
      uint64_t len = h[1] & 0x7F;
      if (h[1] & 0x80) return fail("masked frame from server");
      if (len == 126) {
        uint8_t e[2];
        if (!readExact(e, 2)) return fail("short frame length");
        len = ((uint64_t)e[0] << 8) | e[1];
      } else if (len == 127) {
        uint8_t e[8];
        if (!readExact(e, 8)) return fail("short frame length");
        len = 0;
        for (uint8_t b : e) len = (len << 8) | b;
      }

      if (opcode == 0x0 || opcode == 0x2) {  // continuation / binary: MQTT bytes
        remaining_ = len;
        continue;
      }
      if (len > 125) return fail("oversized control or text frame");
      uint8_t payload[125];
      if (!readExact(payload, len)) return fail("short control frame");
      if (opcode == 0x8) {  // close
        Serial.println("WebSocket: closed by server");
        sendFrame(0x8, nullptr, 0);
        open_ = false;
        tls_.stop();
        return false;
      }
      if (opcode == 0x9) sendFrame(0xA, payload, len);  // ping -> pong
      // Pong and text frames are ignored.
    }
    return true;
  }
};
