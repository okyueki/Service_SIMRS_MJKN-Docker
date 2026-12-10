# Referensi REST & SSE API — Khanza HMS Mobile JKN Service

Semua endpoint dilayani oleh FastAPI pada `src/mobilejkn/web/app.py` (default port `5105`). Dokumentasi OpenAPI interaktif bawaan FastAPI juga tersedia pada `/docs` dan `/openapi.json` saat service berjalan.

> **Catatan Keamanan:** Endpoint API belum menerapkan autentikasi bawaan. Pada lingkungan produksi, batasi akses port `5105` ke jaringan internal rumah sakit atau pasang *reverse proxy* dengan autentikasi & TLS.

---

## 1. Health & Status Worker

### `GET /health`
Mengecek kesehatan service dan konektivitas database terakhir yang diketahui `SyncRunner`.

**Contoh Respons (`200 OK`):**
```json
{
  "healthy": true,
  "worker_running": true,
  "status": "Aktif",
  "db_connected": true,
  "db_message": "Terhubung ke localhost:3306/sik"
}
```
> `healthy` bernilai `true` selama `db_connected` bukan `false` (termasuk `null` sebelum cek pertama selesai).

---

### `GET /api/status`
Mengembalikan snapshot status `SyncRunner` saat ini.

**Contoh Respons (`200 OK`):**
```json
{
  "status": "Aktif",
  "paused": false,
  "is_syncing": false,
  "countdown_seconds": 142,
  "tanggal1": "2026-12-09",
  "tanggal2": "2026-12-09",
  "db_connected": true,
  "db_message": "Terhubung ke localhost:3306/sik",
  "environment": "DEV",
  "last_cycle_at": "2026-12-09T10:05:02",
  "last_summary": {
    "total_processed": 12,
    "succeeded": 5,
    "failed": 0,
    "cancelled": 1,
    "errors": []
  },
  "state_seq": 42,
  "log_seq": 18,
  "log_count": 18
}
```

---

## 2. Log & Streaming Real-Time (SSE)

### `GET /api/logs`
Mengambil log di memori (`deque` dengan kapasitas `ui.max_log_lines`).

- **Query Parameters:**
  - `after_seq` (`int`, opsional, `>= 0`, default `0`): hanya mengembalikan log dengan `seq > after_seq`.

**Contoh Respons (`200 OK`):**
```json
{
  "logs": [
    {
      "seq": 1,
      "level": "info",
      "message": "Memulai siklus sync (2026-12-09 s/d 2026-12-09, hari=RABU)",
      "timestamp": "2026-12-09T10:05:01",
      "category": "sync",
      "no_rawat": "",
      "kodebooking": "",
      "task_id": ""
    }
  ],
  "total": 1
}
```

---

### `DELETE /api/logs`
Membersihkan buffer log di memori.

**Respons (`200 OK`):** `{"cleared": true}`

---

### `GET /api/events` (Server-Sent Events)
Stream `text/event-stream` untuk pembaruan status dan log secara real-time di dashboard.

- **Event `snapshot`** (dikirim sekali saat koneksi dibuka): `{"snapshot": {...}, "logs": [...]}`
- **Event `update`** (dikirim setiap `state_seq` berubah): `{"snapshot": {...}, "logs": [...]}` (hanya berisi log baru sejak `last_log_seq`).

---

## 3. Kontrol Sinkronisasi

### `POST /api/sync/trigger`
Menjadwalkan satu siklus sinkronisasi manual segera. Jika siklus lain sedang berjalan, trigger dilewati.

**Respons (`200 OK`):**
```json
{
  "queued": true,
  "message": "Siklus sinkronisasi manual dijadwalkan."
}
```

---

### `POST /api/sync/pause`
Menjeda atau melanjutkan pemicu sinkronisasi otomatis terjadwal (sinkronisasi manual tetap bisa dipicu).

**Request Body:**
```json
{
  "paused": true
}
```

**Respons (`200 OK`):** Mengembalikan objek snapshot terbaru (sama seperti `GET /api/status`).

---

### `POST /api/sync/date-range`
Mengubah rentang tanggal aktif (`tanggal1`..`tanggal2`) yang diproses oleh `SyncRunner`.

**Request Body:**
```json
{
  "tanggal1": "2026-12-08",
  "tanggal2": "2026-12-09"
}
```

- **Validasi:** Jika `tanggal1 > tanggal2`, mengembalikan `400 Bad Request`.
- **Respons (`200 OK`):** Mengembalikan snapshot terbaru.

---

## 4. Inspeksi Antrean, Timeline & Pengiriman Manual

### `GET /api/queues`
Memuat 3 daftar antrean dari database Khanza (Check-in Mobile JKN, Antrean Batal, dan Onsite/Non-JKN), lengkap dengan status `task_1..task_7`, `task_99`, `jejak_layanan`, `kroscek_status`, dan `sync_note`.

- **Query Parameters:**
  - `tanggal1` (`YYYY-MM-DD`, opsional — default ke `tanggal1` aktif di `SyncRunner`)
  - `tanggal2` (`YYYY-MM-DD`, opsional — default ke `tanggal2` aktif di `SyncRunner`)
- **Error:**
  - `400`: `tanggal1 > tanggal2`
  - `502`: Gagal mengakses database Khanza

**Respons (`200 OK`):**
```json
{
  "tanggal1": "2026-12-09",
  "tanggal2": "2026-12-09",
  "checkin": [...],
  "cancel": [...],
  "onsite": [...],
  "counts": {"checkin": 10, "cancel": 1, "onsite": 25}
}
```
> **Privasi PII:** Query `checkin` tidak mengambil kolom sensitif `nohp`, `nomorkartu`, maupun `nik`.

---

### `GET /api/timeline`
Menganalisis kronologi aktivitas klinis read-only untuk satu `no_rawat` lintas tabel Khanza (`reg_periksa`, `referensi_mobilejkn_bpjs`, `mutasi_berkas`, `pemeriksaan_ralan`, `rawat_jl_*`, `permintaan_lab`, `permintaan_radiologi`, `resep_obat`).

- **Query Parameters:**
  - `no_rawat` (`string`, wajib, `min_length=1`)
- **Error:** `422` jika `no_rawat` kosong/hilang, `502` jika error database.

**Respons (`200 OK`):**
```json
{
  "no_rawat": "2026/12/09/000001",
  "detected_services": ["Registrasi", "SOAP Poli", "Resep/Farmasi"],
  "sent_tasks": {"1": "2026-12-09 07:25:00", "2": "2026-12-09 07:40:00"},
  "recommended_times": {
    "4": "2026-12-09 08:15:00",
    "5": "2026-12-09 08:20:00",
    "6": "2026-12-09 08:25:00",
    "7": null
  },
  "events": [
    {
      "waktu": "2026-12-09 08:00:00",
      "layanan": "Registrasi Kunjungan",
      "sumber": "reg_periksa",
      "detail": "stts=Sudah, kd_pj=BPJ",
      "task_hint": "-"
    }
  ],
  "warnings": ["mutasi_berkas kosong/tidak dipakai (mode ERM tanpa berkas fisik)."],
  "unavailable_sources": [],
  "sync_note": null
}
```

---

### `GET /api/manual/plan`
Menghasilkan rencana kandidat pengiriman manual Task `1..7` untuk satu kunjungan.

- **Query Parameters:**
  - `no_rawat` (`string`, wajib, `min_length=1`)

**Respons (`200 OK`):**
```json
{
  "no_rawat": "2026/12/09/000001",
  "kodebooking": "2026/12/09/000001",
  "is_checkin": false,
  "nm_pasien": "Budi",
  "stts": "Sudah",
  "needs_add_antrean": false,
  "has_add_antrean_payload": false,
  "has_resep_info": false,
  "warnings": [],
  "steps": [
    {
      "task_id": "1",
      "label": "Mulai Tunggu Admisi",
      "sent_local": "2026-12-09T07:25:00",
      "suggested_time": "2026-12-09T07:25:00",
      "bpjs_time": null,
      "selected_default": false
    }
  ]
}
```

---

### `POST /api/manual/bpjs-tasks`
Mengecek daftar Task ID yang tercatat di server BPJS (`/antrean/getlisttask`) dan opsional menyinkronkannya ke database lokal (`referensi_mobilejkn_bpjs_taskid`).

**Request Body:**
```json
{
  "no_rawat": "2026/12/09/000001",
  "kodebooking": "2026/12/09/000001",
  "sync_to_local": false
}
```

**Respons (`200 OK`):**
```json
{
  "ok": true,
  "code": "200",
  "message": "Ok",
  "inserted": 0,
  "tasks": [
    {"taskid": 1, "wakturs": "09-12-2026 07:25:00 WIB"}
  ]
}
```

---

### `POST /api/manual/send`
Mengirim Task ID terpilih (`"1"` sampai `"7"`) secara berurutan ke BPJS. Jika validasi lokal gagal karena ada task sebelumnya yang ternyata sudah berada di BPJS namun belum tercatat di DB lokal, endpoint otomatis mencoba rekonsiliasi `/antrean/getlisttask` terlebih dahulu.

**Request Body:**
```json
{
  "no_rawat": "2026/12/09/000001",
  "tasks": [
    {"task_id": "2", "waktu": "2026-12-09T07:45:00"},
    {"task_id": "3", "waktu": "2026-12-09T08:00:00"}
  ],
  "include_add_antrean": true
}
```

- **Validasi:**
  - `task_id` harus salah satu dari `"1"`..`"7"` (selain itu mengembalikan `422 Unprocessable Entity`).
  - Duplikat `task_id`, urutan task melompati task sebelumnya, waktu mundur/sama dengan task sebelumnya, waktu melebihi waktu sekarang + 1 menit, atau pasien Non-JKN tanpa jadwal/mapping ketika `include_add_antrean=true` mengembalikan `400 Bad Request`.
  - Kegagalan koneksi DB/BPJS mengembalikan `502 Bad Gateway`.

**Respons (`200 OK`):**
```json
{
  "ok": true,
  "results": [
    {"task_id": "2", "ok": true, "code": "200", "message": "Ok"},
    {"task_id": "3", "ok": true, "code": "200", "message": "Ok"}
  ]
}
```

---

## 5. Konfigurasi Read-Only & Diagnostik

### `GET /api/config`
Mengembalikan konfigurasi aktif yang sudah disanitasi. Kredensial (`password`, `cons_id`, `secret_key`, `user_key`) tidak pernah dikirim; digantikan indikator boolean `has_*`.

### `GET /api/diagnostics/db`
Menguji koneksi MySQL/MariaDB (`SELECT 1`). Mengembalikan `{"ok": bool, "message": str, "detail": ""}`.

### `GET /api/diagnostics/bpjs`
Menguji konektivitas BPJS, HMAC signature, dan dekripsi AES-256-CBC + LZString via `GET /ref/poli`.

### `GET /api/diagnostics/aplicares`
Menguji konektivitas dan kredensial terpisah BPJS Aplicares via `GET /rest/ref/kelas`.

### `GET /api/diagnostics/mapping`
Memeriksa kelengkapan `password_asuransi.kd_pj`, poli belum dimapping di `maping_poli_bpjs`, dokter belum dimapping di `maping_dokter_dpjpvclaim`, serta registrasi hari ini yang belum memiliki `jadwal`.

---

## 7. BPJS Aplicares (Ketersediaan Kamar)

### `GET /api/aplicares/rooms`
Mengambil seluruh mapping pada `aplicare_ketersediaan_kamar` dengan kapasitas & ketersediaan real-time dari `kamar` (`statusdata='1'`) dan membandingkannya dengan `GET /rest/bed/read/{kodeppk}/{start}/{limit}` di server BPJS.

- **Query Parameters:** `fetch_bpjs` (`bool`, default `true`).

### `GET /api/aplicares/ref-kelas`
Mengambil daftar referensi kode kelas kamar dari `GET /rest/ref/kelas`.

### `POST /api/aplicares/sync`
Menjalankan satu siklus sinkronisasi Aplicares (`AplicaresSyncEngine.run_sync`) untuk seluruh ruangan pada `aplicare_ketersediaan_kamar`.

### `POST /api/aplicares/rooms/create` & `POST /api/aplicares/rooms/update`
Mendaftarkan (`/rest/bed/create/{kodeppk}`) atau memperbarui (`/rest/bed/update/{kodeppk}`) satu ruangan ke BPJS Aplicares serta opsional menyimpannya ke tabel lokal `aplicare_ketersediaan_kamar`.

**Request Body:**
```json
{
  "kodekelas": "VIP",
  "koderuang": "B01",
  "namaruang": "Anggrek VIP",
  "kelas": "Kelas VIP",
  "kapasitas": 10,
  "tersedia": 4,
  "save_local": true
}
```

### `POST /api/aplicares/rooms/delete`
Menghapus satu ruangan pada server BPJS Aplicares (`POST /rest/bed/delete/{kodeppk}`) dan opsional menghapus baris mapping lokal (`delete_local: true`).

---

## 6. Panel Server BPJS (Katalog 4.1.3 & 4.1.12–4.1.16)

### `GET /api/bpjs/dashboard`
Mengambil dashboard waktu tunggu BPJS per tanggal atau per bulan.

- **Query Parameters:**
  - `mode`: `"tanggal"` (default) atau `"bulan"`
  - `waktu`: `"server"` (default) atau `"rs"`
  - `tanggal`: `YYYY-MM-DD` (saat `mode=tanggal`, default hari ini)
  - `bulan`: `1..12` (saat `mode=bulan`, default bulan berjalan)
  - `tahun`: `2020..2100` (saat `mode=bulan`, default tahun berjalan)

### `GET /api/bpjs/pendaftaran`
Mengambil daftar antrean terdaftar pada server BPJS dan meng-kroscek statusnya dengan data Khanza lokal (`Check-in RS`, `Onsite RS`, `Batal RS`, atau `Belum Ada di Khanza`).

- **Query Parameters:**
  - `mode`: `"tanggal"` (default) atau `"aktif"`
  - `tanggal`: `YYYY-MM-DD` (saat `mode=tanggal`)
  - `cross_check`: `bool` (default `true`)

### `GET /api/bpjs/jadwal`
Mengambil jadwal dokter HFIS BPJS per poli dan membandingkannya dengan tabel `jadwal` + `maping_dokter_dpjpvclaim` Khanza (`Cocok`, `Jam Berbeda (...)`, atau `Belum Ada di Khanza`).

- **Query Parameters:**
  - `kodepoli`: kode poli BPJS (wajib, mis. `ANA`, `INT`)
  - `tanggal`: `YYYY-MM-DD` (opsional, default hari ini)
