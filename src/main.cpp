// ESP32 IR air-conditioner controller.
//
// Command JSON (from MQTT topic ac/<DEVICE_ID>/cmd, or typed on serial "send {...}"):
//   {"id":"abc","power":"on","mode":"cool","temp":17,"fan":"auto","swing":false}
// All fields except "power" are optional. "id" is echoed back in the ack so the
// server can match it to the request.
//
// Serial console commands (115200 baud):
//   help                  show this list
//   list                  list AC protocols the IR library supports
//   proto <NAME> [model]  set and save the AC protocol (e.g. proto ELECTRA_AC)
//   try <NAME>            send "on, cool, 24" with a protocol, without saving it
//   scan [startIndex]     try every supported protocol, 5 s apart (send any key to stop)
//   send <json>           run a command locally, without MQTT
//   status                show WiFi / MQTT / protocol state

#include <Arduino.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <Preferences.h>
#include <IRremoteESP8266.h>
#include <IRac.h>
#include <IRutils.h>

#if __has_include("secrets.h")
#include "secrets.h"
#else
#error "Copy include/secrets.example.h to include/secrets.h and fill in your values"
#endif

#ifndef MQTT_WEBSOCKET
#define MQTT_WEBSOCKET 0
#endif
#ifndef MQTT_WS_PATH
#define MQTT_WS_PATH "/mqtt"
#endif
#if MQTT_WEBSOCKET
#include "ws_client.h"
#endif

static const String TOPIC_CMD    = String("ac/") + DEVICE_ID + "/cmd";
static const String TOPIC_STATUS = String("ac/") + DEVICE_ID + "/status";
static const String TOPIC_ONLINE = String("ac/") + DEVICE_ID + "/online";

IRac ac(IR_SEND_PIN);
Preferences prefs;
WiFiClientSecure tlsClient;
#if MQTT_WEBSOCKET
WsClient wsClient(tlsClient, MQTT_WS_PATH);
PubSubClient mqtt(wsClient);
#else
PubSubClient mqtt(tlsClient);
#endif

decode_type_t acProtocol = decode_type_t::UNKNOWN;
int16_t acModel = -1;  // -1 = library default model for the protocol

// MQTT is skipped while secrets.h still holds the template placeholder for the broker.
bool mqttConfigured() { return strncmp(MQTT_HOST, "xxxxxxxx", 8) != 0; }

// ---------------------------------------------------------------- IR

// Fills ac.next from a command and sends it. Returns an error message, or "" on success.
String sendAcCommand(JsonVariantConst cmd, decode_type_t protocol, int16_t model) {
  if (!IRac::isProtocolSupported(protocol)) return "unsupported protocol";

  const char* power = cmd["power"] | "on";
  bool on;
  if (!strcasecmp(power, "on")) on = true;
  else if (!strcasecmp(power, "off")) on = false;
  else return "power must be on/off";

  int temp = cmd["temp"] | 24;
  if (temp < 16 || temp > 30) return "temp must be 16-30";

  stdAc::state_t& s = ac.next;
  s.protocol = protocol;
  s.model = model;
  s.power = on;
  s.mode = IRac::strToOpmode(cmd["mode"] | "cool", stdAc::opmode_t::kCool);
  s.celsius = true;
  s.degrees = temp;
  s.fanspeed = IRac::strToFanspeed(cmd["fan"] | "auto", stdAc::fanspeed_t::kAuto);
  s.swingv = (cmd["swing"] | false) ? stdAc::swingv_t::kAuto : stdAc::swingv_t::kOff;
  s.swingh = stdAc::swingh_t::kOff;
  s.light = true;
  s.beep = true;

  Serial.printf("IR -> %s: power=%s mode=%s temp=%d fan=%s\n",
                typeToString(protocol).c_str(), on ? "on" : "off",
                IRac::opmodeToString(s.mode).c_str(), temp,
                IRac::fanspeedToString(s.fanspeed).c_str());
  if (!ac.sendAc()) return "send failed";
  return "";
}

// Runs a command coming from MQTT or serial and publishes the ack.
void handleCommand(const char* json, size_t len) {
  JsonDocument doc;
  DeserializationError err = deserializeJson(doc, json, len);

  JsonDocument ack;
  if (err) {
    ack["ok"] = false;
    ack["error"] = String("bad json: ") + err.c_str();
  } else {
    if (!doc["id"].isNull()) ack["id"] = doc["id"];
    String e = sendAcCommand(doc.as<JsonVariantConst>(), acProtocol, acModel);
    ack["ok"] = e.isEmpty();
    if (!e.isEmpty()) ack["error"] = e;
  }

  String out;
  serializeJson(ack, out);
  Serial.println("ack: " + out);
  if (mqtt.connected()) mqtt.publish(TOPIC_STATUS.c_str(), out.c_str());
}

// ---------------------------------------------------------------- protocol settings

void loadProtocol() {
  prefs.begin("ac", true);
  String name = prefs.getString("proto", DEFAULT_AC_PROTOCOL);
  acModel = prefs.getShort("model", -1);
  prefs.end();
  acProtocol = strToDecodeType(name.c_str());
}

void saveProtocol(decode_type_t p, int16_t model) {
  prefs.begin("ac", false);
  prefs.putString("proto", typeToString(p));
  prefs.putShort("model", model);
  prefs.end();
  acProtocol = p;
  acModel = model;
}

void listProtocols() {
  int i = 0;
  for (int p = 0; p <= kLastDecodeType; p++) {
    auto t = static_cast<decode_type_t>(p);
    if (IRac::isProtocolSupported(t))
      Serial.printf("%3d  %s\n", i++, typeToString(t).c_str());
  }
}

void sendTestOn(decode_type_t p) {
  JsonDocument d;
  d["power"] = "on";
  d["mode"] = "cool";
  d["temp"] = 24;
  String e = sendAcCommand(d.as<JsonVariantConst>(), p, -1);
  if (!e.isEmpty()) Serial.println("error: " + e);
}

// Sends "on, cool 24" with every supported protocol so you can see which one
// makes the AC beep. Any key on serial stops the scan.
void scanProtocols(int startIndex) {
  Serial.println("Scanning. Watch the AC; press Enter to stop.");
  while (Serial.available()) Serial.read();
  int i = 0;
  for (int p = 0; p <= kLastDecodeType; p++) {
    auto t = static_cast<decode_type_t>(p);
    if (!IRac::isProtocolSupported(t)) continue;
    if (i++ < startIndex) continue;
    Serial.printf("[%d] ", i - 1);
    sendTestOn(t);
    for (int ms = 0; ms < 5000; ms += 50) {
      if (Serial.available()) {
        Serial.printf("Stopped. Last sent: [%d] %s\n", i - 1, typeToString(t).c_str());
        while (Serial.available()) Serial.read();
        return;
      }
      delay(50);
    }
  }
  Serial.println("Scan finished.");
}

// ---------------------------------------------------------------- serial console

void printHelp() {
  Serial.println(
      "Commands:\n"
      "  list                  list supported AC protocols\n"
      "  proto <NAME> [model]  set + save protocol\n"
      "  try <NAME>            send on/cool/24 with a protocol (not saved)\n"
      "  scan [startIndex]     try all protocols, 5 s apart\n"
      "  send <json>           run a command locally\n"
      "  status                show state\n"
      "  nettest               diagnose MQTT connection (DNS/TCP/TLS)");
}

void printStatus() {
  Serial.printf("WiFi: %s  IP: %s\n", WiFi.isConnected() ? "connected" : "disconnected",
                WiFi.localIP().toString().c_str());
  Serial.printf("MQTT: %s  via %s:%u  topic: %s\n",
                !mqttConfigured() ? "not configured (MQTT_HOST in secrets.h)"
                : mqtt.connected() ? "connected" : "disconnected",
                MQTT_WEBSOCKET ? "WebSocket" : "TCP", (unsigned)MQTT_PORT, TOPIC_CMD.c_str());
  Serial.printf("Protocol: %s  model: %d\n", typeToString(acProtocol).c_str(), acModel);
}

// Step-by-step connectivity check: DNS -> plain TCP -> TLS, to find where MQTT fails.
void netTest() {
  if (!WiFi.isConnected()) { Serial.println("WiFi not connected"); return; }

  IPAddress ip;
  Serial.printf("1. DNS %s ... ", MQTT_HOST);
  if (!WiFi.hostByName(MQTT_HOST, ip)) { Serial.println("FAILED"); return; }
  Serial.println(ip.toString());

  const uint16_t ports[] = {443, (uint16_t)MQTT_PORT};
  for (uint16_t port : ports) {
    WiFiClient tcp;
    Serial.printf("2. TCP %s:%u ... ", ip.toString().c_str(), port);
    bool ok = tcp.connect(ip, port, 5000);
    Serial.println(ok ? "ok" : "FAILED");
    tcp.stop();
  }

  // Disconnect MQTT so the shared TLS client is free for the test.
  mqtt.disconnect();
  tlsClient.stop();
  Serial.printf("3. TLS %s:%u ... ", MQTT_HOST, MQTT_PORT);
  if (tlsClient.connect(MQTT_HOST, MQTT_PORT)) {
    Serial.println("ok");
  } else {
    char err[128] = "";
    tlsClient.lastError(err, sizeof(err));
    Serial.printf("FAILED: %s\n", err);
  }
  tlsClient.stop();
#if MQTT_WEBSOCKET
  Serial.printf("4. WebSocket %s ... ", MQTT_WS_PATH);
  if (wsClient.connect(MQTT_HOST, MQTT_PORT)) Serial.println("ok");  // prints the reason on failure
  wsClient.stop();
#endif
  Serial.printf("Free heap: %u\n", ESP.getFreeHeap());
}

void handleSerialLine(String line) {
  line.trim();
  if (line.isEmpty()) return;
  int sp = line.indexOf(' ');
  String cmd = sp < 0 ? line : line.substring(0, sp);
  String arg = sp < 0 ? "" : line.substring(sp + 1);
  arg.trim();

  if (cmd == "help") printHelp();
  else if (cmd == "list") listProtocols();
  else if (cmd == "status") printStatus();
  else if (cmd == "nettest") netTest();
  else if (cmd == "scan") scanProtocols(arg.toInt());
  else if (cmd == "send") handleCommand(arg.c_str(), arg.length());
  else if (cmd == "try" || cmd == "proto") {
    int sp2 = arg.indexOf(' ');
    String name = sp2 < 0 ? arg : arg.substring(0, sp2);
    int16_t model = sp2 < 0 ? -1 : arg.substring(sp2 + 1).toInt();
    name.toUpperCase();
    decode_type_t p = strToDecodeType(name.c_str());
    if (!IRac::isProtocolSupported(p)) {
      Serial.println("Unknown/unsupported protocol. Use 'list'.");
    } else if (cmd == "try") {
      sendTestOn(p);
    } else {
      saveProtocol(p, model);
      Serial.printf("Saved protocol %s model %d\n", typeToString(p).c_str(), model);
    }
  } else {
    Serial.println("Unknown command.");
    printHelp();
  }
}

void pollSerial() {
  static String buf;
  while (Serial.available()) {
    char c = Serial.read();
    if (c == '\n' || c == '\r') {
      handleSerialLine(buf);
      buf = "";
    } else if (buf.length() < 512) {
      buf += c;
    }
  }
}

// ---------------------------------------------------------------- network

void onMqttMessage(char* topic, byte* payload, unsigned int len) {
  Serial.printf("MQTT %s: %.*s\n", topic, (int)len, (const char*)payload);
  handleCommand((const char*)payload, len);
}

void maintainNetwork() {
  static uint32_t lastAttempt = 0;
  static uint32_t failures = 0;
  static bool wasWifiConnected = false;

  bool wifiNow = WiFi.isConnected();
  if (wifiNow != wasWifiConnected) {
    wasWifiConnected = wifiNow;
    if (wifiNow) Serial.printf("WiFi connected, IP %s\n", WiFi.localIP().toString().c_str());
    else Serial.println("WiFi disconnected");
  }

  if (!mqttConfigured() || !wifiNow || mqtt.connected()) return;
  if (millis() - lastAttempt < 15000) return;
  lastAttempt = millis();

  String clientId = String("esp32-ac-") + DEVICE_ID + "-" + String((uint32_t)ESP.getEfuseMac(), HEX);
  // Last will: broker publishes "0" on the online topic if we drop off.
  if (mqtt.connect(clientId.c_str(), MQTT_USER, MQTT_PASSWORD,
                   TOPIC_ONLINE.c_str(), 1, true, "0")) {
    Serial.println("MQTT connected");
    failures = 0;
    mqtt.publish(TOPIC_ONLINE.c_str(), "1", true);
    mqtt.subscribe(TOPIC_CMD.c_str(), 1);
  } else {
    // Print the first failure, then only every 4th, to keep the console usable.
    if (failures++ % 4 == 0) Serial.printf("MQTT connect failed, state=%d (retrying)\n", mqtt.state());
  }
}

// ---------------------------------------------------------------- main

void setup() {
  Serial.begin(115200);
  delay(200);
  Serial.println("\n== ESP32 AC controller ==");

  ac.next.protocol = decode_type_t::UNKNOWN;
  loadProtocol();

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  // Prototype: TLS without certificate check. For production, set the
  // broker's root CA with tlsClient.setCACert(...).
  tlsClient.setInsecure();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setCallback(onMqttMessage);
  mqtt.setBufferSize(512);
  mqtt.setKeepAlive(30);

  printStatus();
  printHelp();
}

void loop() {
  pollSerial();
  maintainNetwork();
  mqtt.loop();
}
