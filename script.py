import paho.mqtt.client as mqtt
import json
import csv
import os
import time
import logging
import binascii
import struct
from io import BytesIO

# === CONFIGURATION ===
broker = "192.168.156.232"
port = 1883
topic = "esp32/sensor"
csv_filename = "mqtt_sensor_data.csv"
log_filename = "mqtt_client.log"

# === SETUP LOGGING ===
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_filename),
        logging.StreamHandler()
    ]
)

# === SETUP CSV FILE ===
if not os.path.isfile(csv_filename):
    with open(csv_filename, mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow([
            "Temperature (°C)", 
            "Humidity (%)", 
            "Temp Alert", 
            "Humidity Alert", 
            "Sent Timestamp", 
            "Received Timestamp", 
            "Latency (sec)", 
            "Readable Received Time",
            "Compression Status",
            "Original Size (bytes)",
            "Compressed Size (bytes)",
            "Compression Ratio (%)"
        ])
else:
    # Update headers in existing file (optional)
    with open(csv_filename, mode='r', newline='') as file:
        rows = list(csv.reader(file))
    
    if len(rows) > 0:  # File has content
        rows[0] = [
            "Temperature (°C)", 
            "Humidity (%)", 
            "Temp Alert", 
            "Humidity Alert", 
            "Sent Timestamp(milliisec)", 
            "Received Timestamp(milliisec)", 
            "Latency (milliisec)", 
            "Readable Received Time",
            "Compression Status",
            "Original Size (bytes)",
            "Compressed Size (bytes)",
            "Compression Ratio (%)"
        ]
        
        with open(csv_filename, mode='w', newline='') as file:
            writer = csv.writer(file)
            writer.writerows(rows)
# === TAMP DECOMPRESSION MODULE ===
# Huffman table for pattern sizes 
# (based on the official TAMP implementation)
_FLUSH = object()
_HUFFMAN_LOOKUP = {
    0b0: 0,
    0b11: 1,
    0b1000: 2,
    0b1011: 3,
    0b10100: 4,
    0b100100: 5,
    0b100110: 6,
    0b101011: 7,
    0b1001011: 8,
    0b1010100: 9,
    0b10010100: 10,
    0b10010101: 11,
    0b10101010: 12,
    0b100111: 13,
    0b10101011: _FLUSH,
}

class BitReader:
    """Bit reader for TAMP compressed data"""
    def __init__(self, data):
        self.data = data
        self.byte_pos = 0
        self.bit_pos = 0
        self.buffer = 0
        self.bits_in_buffer = 0
        
    def read(self, num_bits):
        """Read specified number of bits"""
        # Make sure we have enough bits in the buffer
        while self.bits_in_buffer < num_bits:
            if self.byte_pos >= len(self.data):
                raise EOFError("End of data reached")
            
            # Add the next byte to the buffer
            self.buffer = (self.buffer << 8) | self.data[self.byte_pos]
            self.bits_in_buffer += 8
            self.byte_pos += 1
        
        # Extract the requested bits
        self.bits_in_buffer -= num_bits
        result = (self.buffer >> self.bits_in_buffer) & ((1 << num_bits) - 1)
        
        return result
    
    def read_huffman(self):
        """Read a Huffman-encoded value"""
        code = 0
        for _ in range(8):  # Max code length is 8 bits
            code = (code << 1) | self.read(1)
            if code in _HUFFMAN_LOOKUP:
                return _HUFFMAN_LOOKUP[code]
        raise RuntimeError("Invalid Huffman code")

class RingBuffer:
    """Circular buffer for the TAMP decompression window"""
    def __init__(self, size):
        self.buffer = bytearray(size)
        self.pos = 0
        self.size = size
        
        # Initialize with default dictionary
        # This simulates the "tamp.initialize_dictionary" function
        self.initialize_default_dictionary()
        
    def initialize_default_dictionary(self):
        """Initialize the ring buffer with default values (based on TAMP defaults)"""
        # Standard ASCII characters
        for i in range(32, 127):
            self.buffer[i] = i
        
        # Common sequences (just a simplified example)
        common_seqs = [b" the ", b" and ", b" to ", b" of ", b" in ", b" is ", b" that "]
        pos = 127
        for seq in common_seqs:
            for b in seq:
                self.buffer[pos] = b
                pos += 1
                if pos >= self.size:
                    break
            if pos >= self.size:
                break
                
    def write_byte(self, byte):
        """Write a byte to the buffer"""
        self.buffer[self.pos] = byte
        self.pos = (self.pos + 1) % self.size
        
    def write_bytes(self, data):
        """Write multiple bytes to the buffer"""
        for b in data:
            self.write_byte(b)
            
    def copy(self, index, length):
        """Copy bytes from index to current position"""
        result = bytearray(length)
        for i in range(length):
            byte = self.buffer[(index + i) % self.size]
            result[i] = byte
            self.write_byte(byte)
        return result

class TampDecompressor:
    """TAMP decompressor following the official implementation"""
    def __init__(self, data):
        self.data = data
        self.reader = None
        self.output = BytesIO()
        self.window = None
        self.window_bits = 0
        self.literal_bits = 0
        self.custom_dict = False
        self.min_pattern_size = 0
        
    def parse_header(self):
        """Parse TAMP header following the official format"""
        # Create bit reader for the data
        self.reader = BitReader(self.data)
        
        # Read header fields
        self.window_bits = self.reader.read(3) + 8  # 8-15
        self.literal_bits = self.reader.read(2) + 5  # 5-8
        self.custom_dict = self.reader.read(1) == 1
        reserved = self.reader.read(1)
        more_header_bytes = self.reader.read(1)
        
        # Check for unsupported features
        if reserved:
            raise ValueError("Reserved bit set in header")
        if more_header_bytes:
            raise ValueError("Extended header not supported")
        if self.custom_dict:
            raise ValueError("Custom dictionary not supported")
            
        # Create window buffer of appropriate size
        self.window = RingBuffer(1 << self.window_bits)
        
        # Calculate minimum pattern size
        # The min pattern size depends on the compression economics
        # Simplified version:
        self.min_pattern_size = 2
        
        # Log header info
        logging.info(f"TAMP header: window_bits={self.window_bits}, literal_bits={self.literal_bits}, "
                     f"custom_dict={self.custom_dict}, window_size={1 << self.window_bits}")
        
    def decompress(self):
        """Decompress TAMP data to bytes"""
        try:
            self.parse_header()
            
            while True:
                try:
                    # Read token type (literal or match)
                    is_literal = self.reader.read(1) == 1
                    
                    if is_literal:
                        # Handle literal byte
                        byte = self.reader.read(self.literal_bits)
                        self.window.write_byte(byte)
                        self.output.write(bytes([byte]))
                    else:
                        # Handle match pattern (using Huffman encoding for size)
                        match_size = self.reader.read_huffman()
                        
                        # Check for FLUSH code
                        if match_size is _FLUSH:
                            # Clear bit buffer and continue
                            continue
                            
                        # Actual match size is encoded size + min_pattern_size
                        match_size += self.min_pattern_size
                        
                        # Read match index
                        index = self.reader.read(self.window_bits)
                        
                        # Copy bytes from window
                        match_data = self.window.copy(index, match_size)
                        self.output.write(match_data)
                        
                except EOFError:
                    # End of compressed data
                    break
                    
            return self.output.getvalue()
            
        except Exception as e:
            logging.error(f"TAMP decompression error: {e}")
            return None

try:
    # Try to import the official TAMP module if available
    import tamp
    HAS_TAMP_MODULE = True
    logging.info("Using official TAMP module for decompression")
except ImportError:
    HAS_TAMP_MODULE = False
    logging.info("Official TAMP module not available, using fallback implementation")

# === DECOMPRESSION FUNCTION ===
def try_decompress(payload):
    """
    Try to decompress the payload.
    First attempt with TAMP, then with raw JSON parsing.
    
    Returns: (decompressed_data, is_compressed, original_size, compressed_size)
    """
    # Log the first few bytes for debugging
    payload_hex = binascii.hexlify(payload[:20]).decode('ascii')
    logging.info(f"Payload first bytes: {payload_hex}")
    
    # Check if it's already valid JSON by attempting to decode and parse it
    try:
        payload_str = payload.decode('utf-8')
        json.loads(payload_str)
        # If we get here, it's valid JSON, so it's not compressed
        logging.info("Data is valid JSON, treating as uncompressed")
        return payload, False, len(payload), len(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        # Not valid JSON, may be compressed
        pass
    
    compressed_size = len(payload)
    
    # First, check if we're dealing with a BytesIO-compatible payload
    # The official implementation needs file-like objects
    payload_file = BytesIO(payload)
    
    # # Use our custom TAMP decompressor first, which has better error handling
    # try:
    #     custom_decompressor = TampDecompressor(payload)
    #     decompressed = custom_decompressor.decompress()
        
    #     if decompressed is not None:
    #         # Verify we got valid JSON
    #         try:
    #             decompressed_str = decompressed.decode('utf-8')
    #             json_data = json.loads(decompressed_str)
    #             logging.info(f"Custom TAMP decompression successful: {compressed_size} → {len(decompressed)} bytes")
    #             logging.info(f"Decompressed JSON sample: {decompressed_str[:100]}...")
    #             return decompressed, True, len(decompressed), compressed_size
    #         except (UnicodeDecodeError, json.JSONDecodeError) as e:
    #             logging.warning(f"Custom TAMP decompression produced invalid data: {e}")
    #     else:
    #         logging.warning("Custom TAMP decompression returned None")
    # except Exception as e:
    #     logging.warning(f"Custom TAMP decompression failed: {e}")
    
    # Try to decompress using TAMP library if available
    if HAS_TAMP_MODULE:
        try:
            # Reset the file position for the official library
            payload_file.seek(0)
            
            decompressor = tamp.Decompressor(payload_file)
            decompressed = decompressor.read()
            
            if decompressed is not None:
                # Verify we got valid JSON
                try:
                    decompressed_str = decompressed.decode('utf-8')
                    json_data = json.loads(decompressed_str)
                    logging.info(f"TAMP library decompression successful: {compressed_size} → {len(decompressed)} bytes")
                    logging.info(f"Decompressed JSON sample: {decompressed_str[:100]}...")
                    return decompressed, True, len(decompressed), compressed_size
                except (UnicodeDecodeError, json.JSONDecodeError) as e:
                    logging.warning(f"TAMP library decompression produced invalid data: {e}")
            else:
                logging.warning("TAMP library decompression returned None")
        except Exception as e:
            logging.warning(f"TAMP library decompression failed: {e}")
    
    # Try alternate methods, including looking for embedded JSON 
    # Look for JSON starting with "{" (0x7B) or "[" (0x5B)
    try:
        start_index = -1
        for i in range(len(payload)):
            if payload[i] == 0x7B or payload[i] == 0x5B:  # { or [
                # Check if there's a matching closing bracket
                closing = 0x7D if payload[i] == 0x7B else 0x5D  # } or ]
                for j in range(i+1, len(payload)):
                    if payload[j] == closing:
                        start_index = i
                        break
                if start_index >= 0:
                    break
        
        if start_index >= 0:
            # Extract the potential JSON portion
            potential_json = payload[start_index:]
            try:
                json_str = potential_json.decode('utf-8')
                json_data = json.loads(json_str)
                logging.info(f"Found embedded JSON at offset {start_index}")
                return potential_json, True, len(potential_json), compressed_size
            except (UnicodeDecodeError, json.JSONDecodeError) as e:
                logging.warning(f"Embedded JSON extraction failed: {e}")
    except Exception as e:
        logging.warning(f"JSON extraction failed: {e}")
    
    # If we reach this point, we couldn't decompress or extract valid JSON
    # Try a direct byte-by-byte search for common patterns that might indicate corrupt headers
    # Look for sequences like 0x7B ('{') and try to extract data from there
    try:
        for i in range(len(payload)):
            if payload[i] == 0x7B:  # '{'
                try:
                    potential_json = payload[i:]
                    json_str = potential_json.decode('utf-8')
                    json_data = json.loads(json_str)
                    logging.info(f"Found valid JSON at offset {i} after skipping corrupt header")
                    return potential_json, True, len(potential_json), compressed_size
                except:
                    pass
    except Exception as e:
        logging.warning(f"JSON byte search failed: {e}")
    
    # If all decompression attempts fail, return the original payload
    logging.warning("Could not extract valid JSON data. Returning original payload.")
    return payload, False, len(payload), compressed_size

# === MQTT CALLBACKS ===
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logging.info("✅ Connected to MQTT Broker!")
        client.subscribe(topic)
    else:
        logging.error(f"❌ Failed to connect, return code {rc}")

def on_message(client, userdata, msg):
    try:
        logging.info(f"📩 Message received on topic: {msg.topic}")
        received_timestamp = int(time.time())
        readable_time = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(received_timestamp))
        received_timestamp = int(time.time_ns())/1e6
        
        # Try to decompress or extract valid JSON
        payload_bytes = msg.payload
        decompressed_data, is_compressed, original_size, compressed_size = try_decompress(payload_bytes)
        
        # Calculate compression ratio if compressed
        compression_ratio = 0
        if is_compressed and compressed_size > 0 and original_size > 0:
            compression_ratio = 100 - (compressed_size * 100 / original_size)
        
        # Log compression stats
        if is_compressed:
            logging.info(f"Compressed message detected: {compressed_size} bytes → {original_size} bytes ({compression_ratio:.2f}% reduction)")
        else:
            logging.info(f"Uncompressed message: {len(payload_bytes)} bytes")
        
        # Parse JSON
        try:
            payload_str = decompressed_data.decode('utf-8')
            batch = json.loads(payload_str)
            logging.info(f"Successfully parsed JSON: {payload_str[:100]}...")
        except UnicodeDecodeError:
            logging.error("Failed to decode message as UTF-8. Raw data might not be valid text.")
            # Dump the first few bytes for debugging
            logging.error(f"First 20 bytes: {' '.join(f'{b:02x}' for b in decompressed_data[:20])}")
            return
        except json.JSONDecodeError as e:
            logging.error(f"Failed to parse JSON: {e}")
            # Log a sample of the data to help debug
            logging.error(f"Data sample: {payload_str[:100]}...")
            return

        if not isinstance(batch, list):
            logging.warning("⚠️ Payload is not a list. Trying to process as single item.")
            batch = [batch]  # Try to treat as single item
        
        # Save to CSV
        with open(csv_filename, mode='a', newline='') as file:
            writer = csv.writer(file)
            sent_ts=-1
            for entry in batch:
                sent_ts = max(sent_ts, entry.get("timestamp", 0))
            
            for entry in batch:
                temp = entry.get("temperature")
                hum = entry.get("humidity")
                temp_alert = entry.get("temp_alert", False)
                hum_alert = entry.get("humidity_alert", False)
                # sent_ts = entry.get("timestamp", 0)
                latency = received_timestamp - int(sent_ts) if sent_ts else 0

                writer.writerow([
                    temp, 
                    hum, 
                    temp_alert, 
                    hum_alert, 
                    sent_ts, 
                    received_timestamp, 
                    latency, 
                    readable_time,
                    "TAMP Compressed" if is_compressed else "Uncompressed",
                    original_size,
                    compressed_size if is_compressed else "N/A",
                    f"{compression_ratio:.2f}%" if is_compressed else "N/A"
                ])

        logging.info(f"✅ Batch of {len(batch)} readings saved to CSV.")

    except Exception as e:
        logging.error(f"⚠️ Error processing message: {e}", exc_info=True)

# === MAIN SCRIPT ===
def main():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message

    # Set up reconnection parameters
    client.reconnect_delay_set(min_delay=1, max_delay=120)
    
    try:
        logging.info(f"🔗 Connecting to MQTT broker at {broker}:{port}...")
        client.connect(broker, port, keepalive=60)
        client.loop_forever()
    except KeyboardInterrupt:
        logging.info("Script terminated by user")
        client.disconnect()
    except Exception as e:
        logging.error(f"Unexpected error: {e}", exc_info=True)
        time.sleep(10)  # Wait before potential restart

if __name__ == "__main__":
    main()

