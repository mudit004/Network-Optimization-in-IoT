#include <AsyncTCP.h>
#include <WiFi.h>
#include <AsyncMqttClient.h>
#include <ArduinoJson.h>
#include <NTPClient.h>
#include <WiFiUdp.h>
#include <time.h>

// Include TAMP library headers
#include "compressor.h"

// No custom header needed as the library handles this internally

// WiFi credentials
#define WIFI_SSID "Redmi Note 10S"
#define WIFI_PASSWORD "mudit@2004"

// MQTT Broker settings
#define MQTT_HOST IPAddress(192, 168, 156, 232)
#define MQTT_PORT 1883
#define MQTT_PUBLISH_TOPIC "esp32/sensor"
#define MQTT_SUBSCRIBE_TOPIC "esp32/sensor"

// Batch Parameters
#define BATCH_SIZE 5
#define PUBLISH_INTERVAL_MS 5000

// Define QoS macros
#define MQTT_QOS_PUBLISH 1
#define MQTT_QOS_SUBSCRIBE 1

// Thresholds for Edge Processing
#define MIN_TEMP 18.0
#define MAX_TEMP 35.0
#define MIN_HUMIDITY 40.0
#define MAX_HUMIDITY 90.0

#define NTP_SERVER "129.6.15.28"
#define GMT_OFFSET_SEC 19800  // 5 hours 30 minutes in seconds
#define DAYLIGHT_OFFSET_SEC 0

// Buffer sizes
#define JSON_BUFFER_SIZE 1024
#define COMPRESSED_BUFFER_SIZE 1024

// TAMP specific settings
#define TAMP_WINDOW_BITS 10  // 1024-byte window
#define TAMP_WINDOW_SIZE (1 << TAMP_WINDOW_BITS)
#define TAMP_LITERAL_BITS 8  // Use full byte for encoding

// Increased stack sizes for tasks
#define SENSOR_TASK_STACK_SIZE 8192
#define MQTT_TASK_STACK_SIZE 8192

// Initialize WiFi and MQTT clients
AsyncMqttClient mqttClient;
WiFiUDP ntpUDP;
NTPClient timeClient(ntpUDP, "pool.ntp.org", 0, 60000);

// Timers for reconnection
TimerHandle_t mqttReconnectTimer;
TimerHandle_t wifiReconnectTimer;

// Edge processing setup
TaskHandle_t sensorTaskHandle;
TaskHandle_t mqttTaskHandle;
SemaphoreHandle_t jsonMutex;  // Added mutex for JSON access

// Global variables with volatile for shared access
volatile bool batchReady = false;
volatile unsigned long lastPublishTime = 0;

// Global JSON document with dynamic allocation
DynamicJsonDocument batchDoc(JSON_BUFFER_SIZE);
JsonArray batchArray;

// TAMP compression related variables
unsigned char tampWindowBuffer[TAMP_WINDOW_SIZE];
TampCompressor tampCompressor;
TampConf tampConf;

// WiFi connection timeout
#define WIFI_TIMEOUT_MS 20000
unsigned long wifiStartTime = 0;

// Function to connect to Wi-Fi with timeout
void connectToWiFi() {
  Serial.println("Connecting to WIFI SSID " + String(WIFI_SSID));
  
  WiFi.mode(WIFI_STA);
  WiFi.disconnect();
  delay(100);
  
  wifiStartTime = millis();
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  
  // Set a timeout for WiFi connection
  while (WiFi.status() != WL_CONNECTED) {
    if (millis() - wifiStartTime > WIFI_TIMEOUT_MS) {
      Serial.println("WiFi connection timeout, restarting...");
      ESP.restart();
      return;
    }
    delay(500);
    Serial.print(".");
  }
  
  Serial.println("");
  Serial.println("WiFi connected, IP address: " + WiFi.localIP().toString());
}

void initializeTime() {
  Serial.println("Setting time using SNTP");

  // Set timezone to IST (UTC+5:30)
  configTime(GMT_OFFSET_SEC, DAYLIGHT_OFFSET_SEC, NTP_SERVER);

  // Wait for time to be set with a timeout
  int retry = 0;
  time_t now = time(NULL);
  while (now < 8 * 3600 * 2 && retry < 50) {
    delay(500);
    Serial.print(".");
    now = time(nullptr);
    retry++;
  }
  
  Serial.println("");
  
  if (now < 8 * 3600 * 2) {
    Serial.println("Time initialization failed!");
  } else {
    Serial.println("Time initialized!");
  }
}

// Function to get current timestamp in milliseconds
// long getTimestampMs() {
//   struct timeval tv;
//   gettimeofday(&tv, NULL);
//   Serial.print("Seconds");
//   Serial.print(tv.tv_sec);
//   Serial.print("\nMicroseconds");
//   Serial.print(tv.tv_usec);
//   return ((tv.tv_sec * 1000) + (tv.tv_usec / 1000));
// }

// Function to connect to MQTT broker
void connectToMqtt() {
  Serial.println("Connecting to MQTT...");
  mqttClient.connect();
}

// Wi-Fi event handler
void WiFiEvent(WiFiEvent_t event) {
  Serial.printf("WiFi event: %d\n", event);
  
  switch (event) {
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      Serial.println("Wi-Fi connected");
      Serial.print("IP address: ");
      Serial.println(WiFi.localIP());
      connectToMqtt();
      break;
    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
      Serial.println("Wi-Fi lost connection");
      xTimerStop(mqttReconnectTimer, 0);
      xTimerStart(wifiReconnectTimer, 0);
      break;
    default:
      break;
  }
}

// MQTT connected handler
void onMqttConnect(bool sessionPresent) {
  Serial.println("Connected to MQTT.");
  Serial.print("Session present: ");
  Serial.println(sessionPresent);

  // Subscribe to topic with QoS defined in macro
  uint16_t packetIdSub = mqttClient.subscribe(MQTT_SUBSCRIBE_TOPIC, MQTT_QOS_SUBSCRIBE);
  Serial.print("Subscribing at QoS ");
  Serial.print(MQTT_QOS_SUBSCRIBE);
  Serial.print(", packetId: ");
  Serial.println(packetIdSub);
}

// MQTT disconnected handler
void onMqttDisconnect(AsyncMqttClientDisconnectReason reason) {
  Serial.println("Disconnected from MQTT.");
  if (WiFi.isConnected()) {
    xTimerStart(mqttReconnectTimer, 0);
  }
}

// MQTT subscribe acknowledgment handler
void onMqttSubscribe(uint16_t packetId, uint8_t qos) {
  Serial.println("Subscribe acknowledged.");
  Serial.print("  packetId: ");
  Serial.println(packetId);
  Serial.print("  qos: ");
  Serial.println(qos);
}

// MQTT message received handler
void onMqttMessage(char* topic, char* payload, AsyncMqttClientMessageProperties properties,
                   size_t len, size_t index, size_t total) {
  Serial.println("Message received:");
  Serial.print("  topic: ");
  Serial.println(topic);
  Serial.print("  qos: ");
  Serial.println(properties.qos);
  
  // Print only part of the payload to avoid buffer issues
  Serial.print("  payload: ");
  if (len > 50) {
    char buffer[51];
    memcpy(buffer, payload, 50);
    buffer[50] = '\0';
    Serial.print(buffer);
    Serial.println("...");
  } else {
    Serial.write((uint8_t*)payload, len);
    Serial.println();
  }

  // // Parse JSON payload with a safe buffer
  // DynamicJsonDocument doc(256);
  // DeserializationError error = deserializeJson(doc, payload, len);
  // if (error) {
  //   Serial.print("deserializeJson() failed: ");
  //   Serial.println(error.c_str());
  //   return;
  // }

  // // Extract timestamp
  // if (doc.containsKey("timestamp")) {
  //   long sentTimestamp = doc["timestamp"];
  //   Serial.print("Sent timestamp: ");
  //   Serial.println(sentTimestamp);
  // }
}

// MQTT publish acknowledgment handler
void onMqttPublish(uint16_t packetId) {
  Serial.print("Publish acknowledged. packetId: ");
  Serial.println(packetId);
}

// Initialize TAMP compressor
void initializeTamp() {
  // Setup TAMP configuration
  tampConf.window = TAMP_WINDOW_BITS;  // 10-bit window (1024 bytes)
  tampConf.literal = TAMP_LITERAL_BITS; // 8-bit literals (full byte)
  tampConf.use_custom_dictionary = false; // No custom dictionary

  // Initialize the compressor
  tamp_res result = tamp_compressor_init(&tampCompressor, &tampConf, tampWindowBuffer);
  if (result == TAMP_OK) {
    Serial.println("TAMP compressor initialized successfully");
  } else {
    Serial.printf("TAMP compressor initialization failed with error: %d\n", result);
  }
}

// Function to compress data with TAMP
bool compressWithTamp(const uint8_t* src, size_t srcLen, uint8_t* dst, size_t* dstLen) {
  // Reset TAMP compressor for a new compression operation
  tamp_compressor_init(&tampCompressor, &tampConf, tampWindowBuffer);
  
  // Output buffer for compressed data
  size_t maxOutputSize = *dstLen;
  size_t outputWritten = 0;
  size_t inputConsumed = 0;
  
  // Compress data and flush, following the example from the documentation
  tamp_res result = tamp_compressor_compress_and_flush(
    &tampCompressor,
    dst, maxOutputSize, &outputWritten,
    src, srcLen, &inputConsumed,
    false  // Don't write flush token for final compression
  );
  
  if (result != TAMP_OK) {
    Serial.printf("TAMP compression failed with error: %d\n", result);
    return false;
  }
  
  // Update total output size
  *dstLen = outputWritten;
  
  // Check if all input was consumed
  if (inputConsumed != srcLen) {
    Serial.printf("Warning: Not all input consumed (%zu/%zu)\n", inputConsumed, srcLen);
  }
  
  return true;
}
// Sensor Data Processing Task (Core 0)
void sensorTask(void * parameter) {
  static unsigned int readingCount = 0;
  static unsigned long lastSensorReadTime = 0;
  
  for(;;) {
    if (millis() - lastSensorReadTime >= 1000) {
      lastSensorReadTime = millis();

      // Simulated Sensor Readings
      float temperature = 25.0 + random(0, 10) * 0.1;
      float humidity = 60.0 + random(0, 10) * 0.1;

      // Edge Processing
      bool tempOutOfRange = (temperature < MIN_TEMP || temperature > MAX_TEMP);
      bool humidityOutOfRange = (humidity < MIN_HUMIDITY || humidity > MAX_HUMIDITY);

      // Create a temporary document outside the critical section
      StaticJsonDocument<128> singleDoc;
      singleDoc["temperature"] = temperature;
      singleDoc["humidity"] = humidity;
      struct timeval tv;
      gettimeofday(&tv, NULL);
      singleDoc["timestamp"] =(tv.tv_sec * 1000) + (tv.tv_usec / 1000);
      if (tempOutOfRange) singleDoc["temp_alert"] = true;
      if (humidityOutOfRange) singleDoc["humidity_alert"] = true;

      // Critical section - add to batch array
      if (xSemaphoreTake(jsonMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        batchArray.add(singleDoc);
        readingCount++;
        xSemaphoreGive(jsonMutex);
        
        Serial.print("\nBuffered Reading Count: ");
        Serial.println(readingCount);
      } else {
        Serial.println("Failed to get mutex for adding sensor data");
      }
    }

    // Check batch full or time elapsed
    if (readingCount >= BATCH_SIZE || millis() - lastPublishTime >= PUBLISH_INTERVAL_MS) {
      if (readingCount > 0) {
        batchReady = true; // Notify MQTT task
        lastPublishTime = millis();
        readingCount = 0;
      }
    }

    vTaskDelay(10 / portTICK_PERIOD_MS); // Small delay to yield CPU
  }
}

void mqttTask(void * parameter) {
  for(;;) {
    if (batchReady && mqttClient.connected()) {
      // Create a separate buffer for serialization
      char jsonBuffer[JSON_BUFFER_SIZE];
      size_t jsonLength = 0;
      
      // Critical section - access batch document
      if (xSemaphoreTake(jsonMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        jsonLength = serializeJson(batchDoc, jsonBuffer, JSON_BUFFER_SIZE);
        
        // Clear document and recreate array while we have the mutex
        batchDoc.clear();
        batchArray = batchDoc.to<JsonArray>();
        
        xSemaphoreGive(jsonMutex);
      } else {
        Serial.println("Failed to get mutex for publishing");
        vTaskDelay(100 / portTICK_PERIOD_MS);
        continue;
      }
      
      // Publish only if we got data
      if (jsonLength > 0) {
        // Prepare buffer for compressed data
        uint8_t compressedBuffer[COMPRESSED_BUFFER_SIZE];
        size_t compressedLength = COMPRESSED_BUFFER_SIZE;
        
        // Print memory stats before compression
        Serial.printf("Free heap before compression: %d bytes\n", ESP.getFreeHeap());
        
        // Attempt to compress the JSON data using TAMP
        bool compressionSuccess = compressWithTamp(
          (uint8_t*)jsonBuffer, jsonLength, 
          compressedBuffer, &compressedLength
        );
        
        if (compressionSuccess && compressedLength < jsonLength) {
          Serial.print("✅ TAMP Compression successful: ");
          Serial.print(jsonLength);
          Serial.print(" → ");
          Serial.print(compressedLength);
          Serial.print(" bytes (");
          Serial.print(100 - (compressedLength * 100 / jsonLength));
          Serial.println("% reduction)");
          
          // Publish compressed data with TAMP header
          mqttClient.publish(MQTT_PUBLISH_TOPIC, MQTT_QOS_PUBLISH, false,
                        (const char*)compressedBuffer, compressedLength);
          Serial.println("📡 MQTT: TAMP compressed batch published!");
        } else {
          // Compression failed or didn't reduce size, send uncompressed
          if (!compressionSuccess) {
            Serial.println("❌ TAMP Compression failed, sending uncompressed data");
          } else {
            Serial.print("❌ TAMP Compression didn't reduce size (");
            Serial.print(compressedLength);
            Serial.print(" >= ");
            Serial.print(jsonLength);
            Serial.println("), sending uncompressed data");
          }
          
          mqttClient.publish(MQTT_PUBLISH_TOPIC, MQTT_QOS_PUBLISH, false,
                        jsonBuffer, jsonLength);
          Serial.print("📡 MQTT: Uncompressed batch published! Size: ");
          Serial.println(jsonLength);
        }
        
        // Print memory stats after operation
        Serial.printf("Free heap after publish: %d bytes\n", ESP.getFreeHeap());
      }
      
      batchReady = false;
    }

    vTaskDelay(10 / portTICK_PERIOD_MS);
  }
}
void setup() {
  Serial.begin(115200);
  delay(1000); // Short delay for serial to initialize properly
  
  Serial.println("\n\n----- ESP32 MQTT Client with TAMP Starting with updated timestamp -----");
  
  // Create mutex for JSON document access
  jsonMutex = xSemaphoreCreateMutex();
  if (jsonMutex == NULL) {
    Serial.println("Error: Could not create mutex");
    while(1); // Stop execution
  }
  
  mqttReconnectTimer = xTimerCreate("mqttTimer", pdMS_TO_TICKS(2000), pdFALSE, (void*)0, reinterpret_cast<TimerCallbackFunction_t>(connectToMqtt));
  wifiReconnectTimer = xTimerCreate("wifiTimer", pdMS_TO_TICKS(2000), pdFALSE, (void*)0, reinterpret_cast<TimerCallbackFunction_t>(connectToWiFi));

  // Initialize JSON array in the document
  batchArray = batchDoc.to<JsonArray>();
  // Set WiFi event handler
  
  connectToWiFi();
  WiFi.onEvent(WiFiEvent);

  // Initialize time
  initializeTime();



  // Setup MQTT client callbacks
  mqttClient.onConnect(onMqttConnect);
  mqttClient.onDisconnect(onMqttDisconnect);
  mqttClient.onSubscribe(onMqttSubscribe);
  mqttClient.onMessage(onMqttMessage);
  mqttClient.onPublish(onMqttPublish);
  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  
  connectToMqtt();

  while(!mqttClient.connected()){
    Serial.print(".");
    delay(2000);
  }
  // Initialize TAMP compressor
  initializeTamp();
  
  // Create timers for reconnection logic

  // Create Edge Processing Task (Core 0) with increased stack size
  xTaskCreatePinnedToCore(
    sensorTask,
    "SensorTask",
    SENSOR_TASK_STACK_SIZE,
    NULL,
    1,
    &sensorTaskHandle,
    0
  );

  // Create MQTT Communication Task (Core 1) with increased stack size
  xTaskCreatePinnedToCore(
    mqttTask,
    "MQTTTask",
    MQTT_TASK_STACK_SIZE,
    NULL,
    1,
    &mqttTaskHandle,
    1
  );
  
  Serial.println("Setup complete, tasks started");
}


void loop() {
  // Feed the watchdog timer to prevent resets
  delay(1000);
  
  // Monitor system status periodically
  static unsigned long lastStatusTime = 0;
  if (millis() - lastStatusTime >= 10000) {
    lastStatusTime = millis();
    
    Serial.print("Free heap: ");
    Serial.println(ESP.getFreeHeap());
    
    Serial.print("WiFi status: ");
    Serial.println(WiFi.status() == WL_CONNECTED ? "Connected" : "Disconnected");
    
    Serial.print("MQTT status: ");
    Serial.println(mqttClient.connected() ? "Connected" : "Disconnected");
  }
}
