// Copy this file to secrets.h and fill in your values.
// secrets.h is git-ignored so credentials never get committed.
#pragma once

// ---- WiFi ----
#define WIFI_SSID      "your-wifi-name"
#define WIFI_PASSWORD  "your-wifi-password"

// ---- MQTT broker (e.g. HiveMQ Cloud free tier) ----
#define MQTT_HOST      "xxxxxxxx.s1.eu.hivemq.cloud"
#define MQTT_PORT      8883            // 8883 = TLS
#define MQTT_USER      "esp32-ac"
#define MQTT_PASSWORD  "change-me"
// Behind a filtering proxy (e.g. NetFree) plain MQTT on 8883 is held up; use MQTT
// over WebSocket instead: set MQTT_WEBSOCKET to 1 and MQTT_PORT to the broker's
// WebSocket TLS port (8084 on EMQX).
#define MQTT_WEBSOCKET 0
// #define MQTT_WS_PATH "/mqtt"

// Unique name of this device; used in the MQTT topics:
//   ac/<DEVICE_ID>/cmd     <- commands (JSON)
//   ac/<DEVICE_ID>/status  -> ack after each command
//   ac/<DEVICE_ID>/online  -> "1" / "0" (retained, last will)
#define DEVICE_ID      "livingroom"

// ---- Hardware ----
#define IR_SEND_PIN    4               // GPIO the IR LED (or its transistor) is on

// Default AC protocol, used until another one is saved with the
// serial command "proto <NAME>". Run "list" / "scan" to find yours.
#define DEFAULT_AC_PROTOCOL  "GREE"
