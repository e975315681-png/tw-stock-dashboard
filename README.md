# 台股與台積電生態系觀察儀表板 (TW Stock & TSMC Dashboard)

整合 FastAPI 即時後端、單頁看盤介面與 GitHub Actions 自動化排程。

## 專案檔案說明
- `main.py`：FastAPI 後端（含 `/api/overview`、`/api/ecosystem`、`/api/potential`、`/api/stock/{symbol}`、`/health` 及首頁 `/`）
- `index.html`：響應式看盤前端介面（自動連線同源 API，連線失敗時自動降級為示範資料）
- `requirements.txt`：Python 相依套件清單
- `Dockerfile` & `.dockerignore`：雲端容器部署設定（鎖定台北時區）
- `.github/workflows/stock-cron.yml`：盤中防休眠（08:50~13:40）＋ 16:30 潛力股日報自動寄信

## 本機測試指令
```bash
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```
開啟瀏覽器前往 `http://localhost:8000` 即可看盤（API 文件在 `/docs`）。
