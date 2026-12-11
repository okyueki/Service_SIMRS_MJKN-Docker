# Docker Service Pembantu Service SIMRS Khanza

Layanan sinkronisasi otomatis **Antrean RS BPJS Kesehatan v2** dan **Pengiriman Service Satu Sehat** untuk membantu service yang sudah ada — **tidak menggantikan** service **SIMKES Khanza**. Berbasis Python & Docker, dilengkapi dashboard web FastAPI + Server-Sent Events (SSE) pada port `5105`.

---

## Layanan yang Didukung

1. **BPJS Antrean RS (Mobile JKN v2)**
   - Sinkronisasi otomatis (default tiap 5 menit): Antrean Batal + Task `99`, Check-in Mobile JKN (Task `1–7`), dan pasien Onsite/Non-JKN (`/antrean/add` & `/antrean/farmasi/add`).
   - Rekonsiliasi `/antrean/getlisttask` anti-duplikasi dan fitur **Kirim Manual Task**.
2. **BPJS Aplicares** *(opsional)*
   - Hitung bed kosong real-time dari database Khanza, kroscek vs server BPJS, dan CRUD ruangan.
3. **Kemenkes SATUSEHAT (FHIR R4)**
   - Berjalan di worker terpisah dengan *rate limiter*, *cooldown* & *circuit breaker* `HTTP 429`:
     - **Fast sync (4 menit)**: `Encounter` Radiologi, `ServiceRequest` Radiologi, dan forwarding Orthanc DICOM Router bila diaktifkan.
     - **Batch lengkap (4 jam + startup)**: `Encounter`, `Condition`, `Procedure`, `Observation` TTV, `Immunization`, Farmasi (`Medication`, `MedicationRequest`, `MedicationDispense`, `MedicationStatement`, `QuestionnaireResponse` telaah resep), `ClinicalImpression`, `CarePlan`, `Composition` Diet/Gizi, `AllergyIntolerance` (butuh `data/alergisatusehat.iyem`), serta pipeline Lab PK/MB & Radiologi.
4. **Orthanc DICOM Router** *(opsional, masih dalam tahap pengembangan)*
   - Forwarding *study* radiologi dari server Orthanc lokal RS ke modality `DICOMROUTER` pada fast sync, batch lengkap, dan sync manual (`enabled: false` secara default; aktifkan konfigurasi Orthanc dan isi URL-nya untuk memakai fitur ini).
   - Study yang berhasil dikirim dicatat di tabel `dicom_router_sent` pada SQLite `satusehat_state.db` berdasarkan modality + `StudyInstanceUID` (fallback ID study Orthanc), sehingga tidak dikirim ulang pada siklus berikutnya atau setelah restart selama volume `/app/data` tetap persisten. Study yang gagal tidak dicatat dan akan dicoba lagi pada siklus berikutnya.
   - Batasan transisi: study yang sudah pernah terkirim sebelum fitur anti-duplikasi ini aktif belum tercatat, jadi study tersebut dapat terkirim satu kali lagi lalu tercatat untuk siklus selanjutnya.

---

## Cara Instal & Menjalankan (Docker Compose)

> **Prasyarat:** Docker Engine + Docker Compose v2 sudah terpasang.

1. Clone repository & siapkan file konfigurasi **sebelum** menjalankan Docker:
   ```bash
   git clone <url-repo-anda>
   cd Service_SIMRS_MJKN-Docker
   mkdir -p data
   cp config.example.json config.json
   cp .env.example .env   # opsional, untuk simpan secret/password di production
   ```
   *(PowerShell Windows: ganti `cp` dengan `Copy-Item` dan `mkdir -p` dengan `mkdir`.)*
2. **Khusus Linux** *(container berjalan sebagai UID `1001`)*: pastikan folder `data/` bisa ditulis container:
   ```bash
   sudo chown -R 1001:1001 data
   ```
3. Isi konfigurasi DB Khanza, BPJS, SATUSEHAT, dan Orthanc (bila dipakai) di `config.json` / `.env`.
   *(Jika MySQL berada di host Linux yang sama, gunakan IP LAN/host server pada `database.host`, bukan `localhost`.)*
4. Build dan jalankan container:
   ```bash
   docker compose up -d --build
   ```
5. Cek status & log:
   ```bash
   curl http://localhost:5105/health
   docker compose logs -f
   ```
   Lalu buka `http://localhost:5105` (atau `http://IP_SERVER:5105`) di browser. Untuk menghentikan: `docker compose down`.

---

## Konfigurasi & Keamanan Singkat

- **Prioritas konfigurasi**: default di `config.py` → `config.json` → environment variable `MJKN_*` (`.env`).
- **Template lengkap**: lihat [config.example.json](config.example.json) dan [.env.example](.env.example).
- **Volume `/app/data`**: simpan `satusehat_state.db` (termasuk catatan anti-duplikasi DICOM Router) dan `alergisatusehat.iyem` di `./data/` agar persisten saat container di-rebuild/restart.
- **Produksi**: set `verify_ssl: true`, gunakan endpoint PROD BPJS & SATUSEHAT, dan jangan ekspos port `5105` ke internet publik tanpa reverse proxy + autentikasi.

---

## Referensi Lanjutan

- [Arsitektur & Detail Teknis (`docs/ARCHITECTURE.md`)](docs/ARCHITECTURE.md)
- [Referensi Endpoint REST & SSE (`docs/API_REFERENCE.md`)](docs/API_REFERENCE.md)
