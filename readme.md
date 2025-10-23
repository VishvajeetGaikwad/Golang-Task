# 🚀 CustomerLabs Golang Task — Webhook Transformer

**Author:** Vishvajeet Gaikwad 
**Position:** Python & GoLang Engineer (3+ years)  
**Email:** 	vishvajeetgaikwad5@gmail.com
**Contact:** +91-8055560997 

---

## 📘 Project Overview

This Go service receives JSON events through a `/ingest` endpoint, transforms them into a structured format, and forwards them asynchronously to a configurable webhook URL.

It uses goroutines and channels for concurrency, environment variables for configuration, and returns `202 Accepted` immediately after receiving the payload.

---

## ⚙️ Features Implemented

✅ HTTP server with `/ingest` endpoint  
✅ Asynchronous worker pool using goroutines  
✅ Configurable via environment variables (`WEBHOOK_URL`, `PORT`, `WORKER_COUNT`)  
✅ Indexed key extraction for attributes and traits  
✅ JSON transformation to required structure  
✅ Logs for success and error responses  
✅ Simple to run locally or via Docker

---

## 🧩 Requirements

- Go 1.20 or higher
- (Optional) Docker installed if containerizing
- Internet access (for sending data to webhook.site)

---

## 🚀 How to Run Locally

### 1️⃣ Clone or copy the project

```bash
git clone https://github.com/yourusername/golang-webhook-transformer.git
cd golang-webhook-transformer
```
