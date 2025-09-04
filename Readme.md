# **Network Optimization in IoT**

This project explores and demonstrates various techniques for optimizing network communication in an IoT environment, specifically focusing on data transmission from an ESP32 microcontroller to a server. The project evaluates different protocols, data handling strategies, and compression methods to improve efficiency, reduce latency, and conserve energy.

## **Project Structure**

The codebase is organized into two primary components:

* **MQTT\_Working2**: This folder contains the Arduino sketch (.ino file) for the ESP32 module. This code is responsible for simulating sensor data, implementing different communication protocols (HTTP and MQTT), and applying various optimizations such as batch processing, edge computing, and data compression.  
* **script.py**: This is a Python client script that runs on the server side. It connects to the MQTT broker and subscribes to the topic where the ESP32 is publishing data. It receives, logs, and analyzes the incoming data to quantify the performance improvements achieved by the optimizations.

## **Key Features**

* **Protocol Comparison**: Direct comparison of HTTP and MQTT for low-latency, small-packet data transmission.  
* **Edge Processing**: Implementation of edge-level data processing on the ESP32's dual-core architecture to offload computations and reduce transmitted data volume.  
* **Batch Transmission**: Aggregation of multiple sensor readings into single payloads to reduce network overhead.  
* **Lightweight Compression**: Use of a memory-efficient compression library (TAMP) to significantly reduce the size of the transmitted data packets.  
* **Performance Metrics**: The Python client logs key performance indicators, including latency, payload size, and transmission frequency, to provide empirical evidence of the optimizations' effectiveness.

## **Setup and Installation**

### **Hardware Requirements**

* 1 x ESP32 Development Board (e.g., ESP32-WROOM-32)  
* A computer to serve as the server/broker machine

### **Software Requirements**

* **For the ESP32**:  
  * Arduino IDE or VS Code with PlatformIO  
  * ESP32 board package installed  
  * Required libraries for HTTP, MQTT, and TAMP (as detailed in your .ino file)  
* **For the Server**:  
  * Python 3.x  
  * Mosquitto MQTT Broker  
  * Required Python libraries (paho-mqtt)

### **Getting Started**

1. **Server Setup**:  
   * Install Python and paho-mqtt: pip install paho-mqtt  
   * Install and run the Mosquitto MQTT broker on your server machine.  
   * Run the Python client to start listening for data: python script.py  
2. **ESP32 Setup**:  
   * Open the MQTT\_Working2.ino file in your Arduino IDE.  
   * Update the Wi-Fi credentials and MQTT broker IP address in the code.  
   * Compile and upload the code to your ESP32 board.

## **Usage**

Once both the ESP32 and the Python script are running, the ESP32 will begin transmitting simulated sensor data. The Python script will print a log of the received messages to the console and save the data to a CSV file for analysis.

You can modify the code in the MQTT\_Working2 folder to switch between different optimization stages (e.g., pure HTTP, MQTT only, MQTT with batching) to observe the impact on the logged data.