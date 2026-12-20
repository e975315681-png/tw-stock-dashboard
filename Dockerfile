FROM python:3.11-slim

# 避免產生 .pyc 檔、即時輸出日誌，並鎖定台灣時區
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Taipei

WORKDIR /app

# 安裝時區資料，確保台股交易日與時間為台北時間 (UTC+8)
RUN apt-get update && \
    apt-get install -y --no-install-recommends tzdata && \
    ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && \
    echo $TZ > /etc/timezone && \
    rm -rf /var/lib/apt/lists/*

# 先安裝依賴以善用 Docker 建置快取
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 複製專案程式碼與 index.html
COPY . .

# Render 預設注入 PORT=10000，維持 workers=1 讓記憶體快取生效並符合免費額度
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1"]
