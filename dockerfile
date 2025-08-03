# ใช้ image พื้นฐานจาก Python 3.10
FROM python:3.10-slim

# กำหนด working directory ภายใน Container
WORKDIR /app

# Copy ไฟล์ทั้งหมดจากโฟลเดอร์ปัจจุบันเข้าไปใน Container
COPY . /app

# ติดตั้ง dependencies ที่จำเป็นสำหรับ pyaudio
RUN apt-get update && apt-get install -y \
    build-essential \
    portaudio19-dev \
    libasound-dev \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# ติดตั้ง Python packages จาก requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# คอมไพล์ gRPC ภายใน Container
RUN python -m grpc_tools.protoc -I. --python_out=. --pyi_out=. --grpc_python_out=. PartiiService.proto

# สั่งให้โปรแกรมรันเมื่อ Container เริ่มต้น
CMD ["python", "partii-client-record-microphone.py 5TrNPQZoA4c55Fu74HULDobvf8tkKMCY"]