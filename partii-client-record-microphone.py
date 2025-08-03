#!/usr/bin/env python3

# For Windows users:
# You may need to install the Microsoft Visual C++ Build Tools to compile PyAudio.
# The easiest way is to install it via pip, which should handle the dependencies.
# pip install pyaudio
# If that fails, you can download a pre-compiled wheel (.whl) file from
# an unofficial repository (like https://www.lfd.uci.edu/~gohlke/pythonlibs/#pyaudio)
# and install it with:
# pip install C:\path\to\your\PyAudio‑0.2.11‑cp310‑cp310‑win_amd64.whl

from __future__ import division

import re
import sys
import configparser
import pyaudio
from six.moves import queue
import sys
import time
import re
import grpc
from threading import Thread

# NOTE: The PartiiService_pb2_grpc and PartiiService_pb2 files must be in the same directory.
import PartiiService_pb2_grpc
import PartiiService_pb2

# --- Global Configuration from config.ini ---
_SERVER_IP = "127.0.0.1"
_SERVER_PORT = 27016
_AUDIO_INPUT = ""
_AUDIO_SAMPLE_RATE = 16000
_AUDIO_CODEC = "LINEAR16"
_PACKAGE_SIZE = 1024
_CHUNK_LEN_SECOND = 0.2
_VERBOSE = 0

_API_KEY = ""
_CLIENT_ID = ""

_VAD_THRESHOLD = 0.5
_NUM_CHANNELS = 1
_DECODE_CHANEL = 0
_MODEL_KEY = "default"
_PROTOCOL = "partii"
_ENABLE_TEXTNORM = "true"
_ENABLE_PARTIAL = "true"
_ENABLE_VAD = "true"
_ENABLE_ENDPOINT = "true"
_NUMBER_TARGET = "english"
_VIEW = "sentent"

# Audio recording parameters
# Using the corrected global variable name for consistency.
CHUNK = int(_AUDIO_SAMPLE_RATE / 10)  # 100ms
EXIT_APP = False
EXIT_APP_STATUS = False


def convMilliFormat(millis):
    """Converts a millisecond timestamp to HH:MM:SS,mmm format."""
    seconds = float(millis)
    mil = int((seconds * 1000) % 1000)
    sec = int((seconds / 1) % 60)
    minute = int((seconds / 60) % 60)
    hour = int((seconds / (60 * 60)) % 24)
    return "{:02d}:{:02d}:{:02d},{:03d}".format(hour, minute, sec, mil)


class MicrophoneStream(object):
    """Opens a recording stream as a generator yielding the audio chunks."""
    def __init__(self, rate, chunk):
        self._rate = rate
        self._chunk = chunk
        # Create a thread-safe buffer of audio data
        self._buff = queue.Queue()
        self.closed = True

    def __enter__(self):
        self._audio_interface = pyaudio.PyAudio()
        self._audio_stream = self._audio_interface.open(
            format=pyaudio.paInt16,
            # The API currently only supports 1-channel (mono) audio
            channels=1, 
            rate=self._rate,
            input=True, 
            frames_per_buffer=self._chunk,
            # Run the audio stream asynchronously to fill the buffer object.
            stream_callback=self._fill_buffer,
        )
        self.closed = False
        return self

    def __exit__(self, type, value, traceback):
        self.stop_rec()
        
    def stop_rec(self):
        """Stops the audio recording stream."""
        self._audio_stream.stop_stream()
        self._audio_stream.close()
        self.closed = True
        # Signal the generator to terminate
        self._buff.put(None)
        self._audio_interface.terminate()
        print("Stop record...")
        
    def _fill_buffer(self, in_data, frame_count, time_info, status_flags):
        """Continuously collect data from the audio stream, into the buffer."""
        self._buff.put(in_data)
        return None, pyaudio.paContinue

    def generator(self):
        """A generator function that yields audio chunks for the gRPC stream."""
        while not self.closed:
            if EXIT_APP:
                self.stop_rec()
                print('Stopping record...')
                return

            chunk = self._buff.get()
            if chunk is None:
                return

            data = [chunk]

            # Now consume whatever other data is still buffered.
            while True:
                try:
                    chunk = self._buff.get(block=False)
                    if chunk is None:
                        return
                    data.append(chunk)
                except queue.Empty:
                    break
            
            # Yield the collected audio data as a gRPC message
            yield PartiiService_pb2.AudioData(
                ByteChunk=b''.join(data), 
                Bytelen=len(b''.join(data)), 
                Datatype=PartiiService_pb2.AudioDataType.SPEECH
            )
            time.sleep(0.1)


def run():
    """Main function to handle the gRPC connection and transcription."""
    global EXIT_APP_STATUS
    
    retries = 3
    timeout = 3

    while retries > 0:
        try:
            # We skip the GetAvailable check as it seems to be an unimplemented method on the server.
            # We proceed directly to establishing the streaming connection.
            with grpc.insecure_channel('{}:{}'.format(_SERVER_IP, _SERVER_PORT)) as channel:
                stub = PartiiService_pb2_grpc.TranscriptionStub(channel)
                
                metadata = (
                    ('apikey', str(_API_KEY)),
                    # Corrected variable name from _AUDIO_SAMPLING_RATE to _AUDIO_SAMPLE_RATE
                    ('sampling-rate', str(_AUDIO_SAMPLE_RATE)),
                    ('client-id', str(_CLIENT_ID)),
                    ('vad-threshold', str(_VAD_THRESHOLD)),
                    ('num-channels', str(_NUM_CHANNELS)),
                    ('decode-channels', str(_DECODE_CHANEL)),
                    ('modelkey', str(_MODEL_KEY)),
                    ('audio-codec', str(_AUDIO_CODEC)),
                    ('protocol', str(_PROTOCOL)),
                    ('enable-textnorm', str(_ENABLE_TEXTNORM)),
                    ('enable-partial', str(_ENABLE_PARTIAL)),
                    ('enable-vad', str(_ENABLE_VAD)),
                    ('enable-endpoint', str(_ENABLE_ENDPOINT)),
                    ('number-target', str(_NUMBER_TARGET))
                )
                
                if _VERBOSE != "0": 
                    print(metadata)

                with MicrophoneStream(_AUDIO_SAMPLE_RATE, CHUNK) as stream:
                    audio_generator = stream.generator()
                    print("\nStart capture audio...")
                    
                    responses = stub.LiveTranscribe(audio_generator, metadata=metadata)
                    
                    for response in responses:
                        if response.Status == PartiiService_pb2.StatusCode.Ok:
                            if response.sentenceType == PartiiService_pb2.ResultType.PARTIAL:
                                if _VERBOSE != "0":
                                    print("sentenceNumber %s " % (response.sentenceNumber))
                                    print("transcript %s " % (response.transcript))
                                    print("confidence %s " % (response.confidence))
                                    print("startTime %s, %s " % (response.startTime, convMilliFormat(response.startTime)))
                                    print("endTime %s, %s " % (response.endTime, convMilliFormat(response.endTime)))
                            
                            elif response.sentenceType == PartiiService_pb2.ResultType.RESULT:
                                if _VIEW == "sentent":
                                    print("sentenceNumber %s " % (response.sentenceNumber))
                                    print("transcript %s " % (response.transcript))
                                    print("confidence %s " % (response.confidence))
                                    print("startTime %s " % (response.startTime))
                                    print("endTime %s " % (response.endTime))
                                
                                if _VIEW == "word":
                                    for w in response.words:
                                        print("\twordNumber %s " % (w.wordNumber))
                                        print("\tword %s " % (w.word))
                                        print("\tconfidence %s " % (w.confidence))
                                        print("\tstartTime %s " % (w.startTime))
                                        print("\tendTime %s " % (w.endTime))
                                        
                                if _VIEW == "phone":
                                    for w in response.words:
                                        for p in w.phones:
                                            print("\t\tphoneNumber %s " % (p.phoneNumber))
                                            print("\t\tphone %s " % (p.phone))
                                            print("\t\tconfidence %s " % (p.confidence))
                                            print("\t\tstartTime %s " % (p.startTime))
                                            print("\t\tendTime %s " % (p.endTime))
                                            
                            elif response.sentenceType == PartiiService_pb2.ResultType.FINISHED:
                                EXIT_APP_STATUS = True
                                if _VERBOSE != "0":
                                    print("Last respond from server [%s] " % (response.transcript))
                                retries = 0
                                break
                        
                        elif response.Status == PartiiService_pb2.StatusCode.Failed:
                            print("ERROR [%s] " % (response.transcript))
                            print('Waiting for %s seconds' % (timeout))
                            time.sleep(timeout)
                            retries -= 1
                            break # Exit the for loop and try to reconnect
            
        except Exception as e:
            print(f"An exception occurred: {e}")
            print('Waiting for %s seconds' % (timeout))
            time.sleep(timeout)
            retries -= 1

    if retries == 0:
        print("Failed to connect after multiple retries. Exiting.")
        global EXIT_APP
        EXIT_APP = True
        
if __name__ == '__main__':
    start_time = time.time()
    config = configparser.ConfigParser()
    config.read('config.ini')

    # Assigning config values to global variables
    _SERVER_IP = config['DEFAULT']['_SERVER_IP']
    _SERVER_PORT = int(config['DEFAULT']['_SERVER_PORT'])
    _AUDIO_SAMPLE_RATE = int(config['DEFAULT']['_AUDIO_SAMPLING_RATE'])
    _AUDIO_CODEC = config['DEFAULT']['_AUDIO_CODEC']
    _CHUNK_LEN_SECOND = config['DEFAULT']['_CHUNK_LEN_SECOND']
    _VERBOSE = config['DEFAULT']['_VERBOSE']
    
    _PACKAGE_SIZE = float(_CHUNK_LEN_SECOND) * float(_AUDIO_SAMPLE_RATE) * 2
    # Ensure sys.argv[1] is provided when running the script
    if len(sys.argv) < 2:
        print("Usage: python3 partii-client-record-microphone.py <API_KEY>")
        sys.exit(1)
        
    _API_KEY = sys.argv[1]
    _CLIENT_ID = config['DEFAULT']['_CLIENT_ID']
    
    _VAD_THRESHOLD = config['DEFAULT']['_VAD_THRESHOLD']
    _NUM_CHANNELS = config['DEFAULT']['_NUM_CHANNELS']
    _DECODE_CHANEL = config['DEFAULT']['_DECODE_CHANEL']
    _MODEL_KEY = config['DEFAULT']['_MODEL_KEY']
    _PROTOCOL = config['DEFAULT']['_PROTOCOL']
    _ENABLE_TEXTNORM = config['DEFAULT']['_ENABLE_TEXTNORM']
    _ENABLE_PARTIAL = config['DEFAULT']['_ENABLE_PARTIAL']
    _ENABLE_VAD = config['DEFAULT']['_ENABLE_VAD']
    _ENABLE_ENDPOINT = config['DEFAULT']['_ENABLE_ENDPOINT']
    _NUMBER_TARGET = config['DEFAULT']['_NUMBER_TARGET']
    _VIEW = config['DEFAULT']['_VIEW']
    
    CHUNK = int(_AUDIO_SAMPLE_RATE / 10)  # 100ms
    
    Thread(target=run).start()
    
    while not EXIT_APP:
        try:
            press_key = input("Press q for stop record? ")
            if press_key == "q":
                EXIT_APP = True
        except EOFError:
            # Handle case where input is not from a terminal
            EXIT_APP = True
        except KeyboardInterrupt:
            # Handle Ctrl+C
            EXIT_APP = True
    
    while not EXIT_APP_STATUS and not EXIT_APP:
        # Wait for the thread to signal completion or the user to exit
        time.sleep(1)
            
    end_time = time.time()
    print("Runtime of the program is ", (end_time - start_time))
