# Arsitektur & Detail Teknis — Khanza HMS Mobile JKN Service

Dokumen ini menjelaskan rancangan arsitektur internal, alur data, aturan bisnis Task ID BPJS Antrean RS, mekanisme kriptografi, serta model konkurensi pada paket `mobilejkn`.

---

## 1. Gambaran Lapisan Arsitektur

Aplikasi dibagi menjadi 6 lapisan dengan batas tanggung jawab yang tegas agar logika domain dapat diuji tanpa ketergantungan database atau jaringan BPJS:

```
┌─────────────────────────────────────────────────────────────────────────┐
│ Web & API Layer (src/mobilejkn/web/)                                    │
│ - FastAPI REST & SSE (/api/events) + SPA Static (index.html, app.js)    │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │
        ┌───────────────────────┴───────────────────────┐
        ▼                                               ▼
┌───────────────────────────────┐       ┌─────────────────────────────────┐
│ Background Worker (runner.py) │       │ On-Demand Inspect/Manual Flows  │
│ - Thread SyncRunner           │       │ - _db_scope() per HTTP request  │
│ - Countdown & daily reset     │       │ - fetch_queue_tables()          │
│ - Log deque + state_seq       │       │ - analyze_service_timeline()    │
└───────────────┬───────────────┘       │ - build_manual_task_plan()      │
                │                       └───────────────┬─────────────────┘
                ▼                                       │
┌───────────────────────────────────────────────────────┴─────────────────┐
│ Domain & Orchestration Layer (src/mobilejkn/services/)                  │
│ - MobileJknSyncEngine (Alur 1, Alur 2, Alur 3, manual & rekonsiliasi)   │
│ - task_calculator.py, service_detector.py, scheduler.py, day_mapper.py  │
└───────────────┬───────────────────────────────────────┬─────────────────┘
                │                                       │
                ▼                                       ▼
┌───────────────────────────────┐       ┌─────────────────────────────────┐
│ Database Layer (db/)          │       │ BPJS Client Layer (bpjs/)       │
│ - DatabaseManager (RLock)     │       │ - MobileJknClient (requests)    │
│ - MobileJknRepository (SQL)   │       │ - auth.py (HMAC, AES, LZString) │
└───────────────┬───────────────┘       └───────────────┬─────────────────┘
                │                                       │
                ▼                                       ▼
       MySQL / MariaDB Khanza                  BPJS Antrean RS API v2
```

### Peta Modul

| Modul | Peran Utama |
| --- | --- |
| [`app.py`](../app.py) | Entrypoint CLI lokal yang menjalankan `mobilejkn.web.app:app` melalui Uvicorn (`MJKN_HOST`, `MJKN_PORT`, `MJKN_LOG_LEVEL`). |
| [`src/mobilejkn/config.py`](../src/mobilejkn/config.py) | Skema dataclass (`AppConfig`), parser & validator JSON, override `MJKN_*`, serta sanitasi view read-only (`sanitize_config_for_display`). |
| [`src/mobilejkn/bpjs/auth.py`](../src/mobilejkn/bpjs/auth.py) | Pembentukan header autentikasi BPJS (HMAC-SHA256) serta dekripsi payload respons (AES-256-CBC + URI-safe LZString). |
| [`src/mobilejkn/bpjs/client.py`](../src/mobilejkn/bpjs/client.py) | HTTP client `MobileJknClient` untuk endpoint `/ref/poli`, `/antrean/*`, `/dashboard/*`, dan `/jadwaldokter/*`. |
| [`src/mobilejkn/bpjs/aplicares_client.py`](../src/mobilejkn/bpjs/aplicares_client.py) | HTTP client `AplicaresClient` dengan kredensial terpisah untuk `/rest/ref/kelas` dan `/rest/bed/*`. |
| [`src/mobilejkn/db/connection.py`](../src/mobilejkn/db/connection.py) | `DatabaseManager` berbasis PyMySQL (`DictCursor`, `autocommit=True`, `utf8mb4`) dengan `ping(reconnect=True)` dan `threading.RLock`. |
| [`src/mobilejkn/db/repositories.py`](../src/mobilejkn/db/repositories.py) | Seluruh query terparameterisasi (`%s`) ke skema SIMKES Khanza, termasuk batch query `IN (...)` terpotong per 500 ID (`_chunked`). |
| [`src/mobilejkn/services/day_mapper.py`](../src/mobilejkn/services/day_mapper.py) | Pemetaan weekday Python ke penamaan hari kerja Khanza (`SENIN`–`SABTU`, Minggu = `AKHAD`). |
| [`src/mobilejkn/services/scheduler.py`](../src/mobilejkn/services/scheduler.py) | Fungsi murni penjadwalan interval sync (`should_trigger_sync`), catch-up reset harian (`should_trigger_daily_reset_catchup`), dan countdown. |
| [`src/mobilejkn/services/task_calculator.py`](../src/mobilejkn/services/task_calculator.py) | Perhitungan waktu deterministik Task 1–3, parsing datetime MySQL/BPJS, dan builder payload `/antrean/add` & `/antrean/farmasi/add`. |
| [`src/mobilejkn/services/service_detector.py`](../src/mobilejkn/services/service_detector.py) | Klasifikasi status kroscek antrean (`classify_queue_kroscek`), deteksi timeline klinis (`analyze_service_timeline`), serta rencana & validasi kirim manual. |
| [`src/mobilejkn/services/queue_queries.py`](../src/mobilejkn/services/queue_queries.py) | Agregasi tabel Check-in, Antrean Batal, dan Onsite dengan status Task 1–7, 99, status kroscek, dan catatan sync terakhir. |
| [`src/mobilejkn/services/sync_engine.py`](../src/mobilejkn/services/sync_engine.py) | Orkestrator utama `MobileJknSyncEngine` untuk Alur 1–3, rekonsiliasi `/antrean/getlisttask`, dan pengiriman manual. |
| [`src/mobilejkn/services/aplicares_sync.py`](../src/mobilejkn/services/aplicares_sync.py) | Orkestrator `AplicaresSyncEngine` untuk hitung bed live `kamar`, kroscek RS vs BPJS, dan push `/rest/bed/update`. |
| [`src/mobilejkn/runner.py`](../src/mobilejkn/runner.py) | `SyncRunner` headless yang mengelola thread worker periodik, buffer log `deque`, state sequence, dan lifecycle resource. |
| [`src/mobilejkn/web/app.py`](../src/mobilejkn/web/app.py) | Aplikasi FastAPI (`create_app`), lifespan worker, endpoint REST & SSE (`/api/events`), serta penyajian SPA statis (`static/`). |

---

## 2. Alur Kerja Sinkronisasi (`MobileJknSyncEngine.run_cycle`)

Setiap siklus sinkronisasi berjalan berurutan dari **Alur 1 → Alur 2 → Alur 3** untuk rentang tanggal `tanggal1..tanggal2`:

```mermaid
flowchart TD
    Start["Mulai Siklus Sync (tanggal1..tanggal2)"] --> Alur1

    subgraph Alur1["Alur 1: Pembatalan & Task 99"]
        A1["Query referensi_mobilejkn_bpjs_batal<br/>(statuskirim='Belum' atau sudah batal tanpa Task 99)"] --> A2{"statuskirim == 'Belum'?"}
        A2 -- Ya --> A3["POST /antrean/batal"]
        A3 -- "code == 200" --> A4["Update statuskirim = 'Sudah'"]
        A2 -- Tidak --> A5
        A4 --> A5{"no_rawat_batal terisi?"}
        A5 -- Ya --> A6["Kirim Task 99 (waktu = tanggalbatal)"]
    end

    Alur1 --> Alur2

    subgraph Alur2["Alur 2: Check-in Mobile JKN (Task 1–7 & 99)"]
        B1["Query referensi_mobilejkn_bpjs<br/>(status='Checkin') + reg_periksa"] --> B2["Batch load Task ID terkirim & input T4–T7"]
        B2 --> B3["Kirim bertahap T1 -> T2 -> T3 berbasis waktu validasi"]
        B3 --> B4["Lanjutkan _process_common_tasks (T4..T7, Farmasi, T99)"]
    end

    Alur2 --> Alur3

    subgraph Alur3["Alur 3: Registrasi Onsite / Non-JKN"]
        C1["Query reg_periksa yang tidak ada di referensi_mobilejkn_bpjs"] --> C2["Cek jadwal dokter & mapping BPJS (kd_poli, kd_dokter)"]
        C2 --> C3{"Belum T1 & kd_pj != kode_bpjs?"}
        C3 -- Ya --> C4["POST /antrean/add (NON JKN)"]
        C3 -- Tidak --> C5["Kirim bertahap T1 -> T2 -> T3 berbasis max(jam_reg, jam_mulai)"]
        C4 -- "code 200/208" --> C5
        C5 --> C6["Lanjutkan _process_common_tasks (T4..T7, Farmasi, T99)"]
    end
```

### Catatan Perilaku Penting pada Siklus Sync

1. **Pengiriman Bertahap & Anti-Duplikasi (`_execute_task_id`)**:
   - Sebelum memanggil `/antrean/updatewaktu`, engine selalu mengecek `referensi_mobilejkn_bpjs_taskid` lokal dan memanggil `POST /antrean/getlisttask` ke server BPJS.
   - Jika Task ID sudah tercatat di BPJS namun belum ada di tabel lokal Khanza, engine langsung **merekonsiliasi** timestamp tersebut ke `referensi_mobilejkn_bpjs_taskid` tanpa mengirim ulang ke BPJS.
   - Jika `getlisttask` mengembalikan `code="201"` dengan pesan `"Data tidak ditemukan"`, kondisi tersebut diperlakukan sebagai antrean baru yang belum memiliki task sama sekali.
   - Task ID lokal **hanya disimpan ke database setelah BPJS merespons `code == "200"`** (atau terkonfirmasi ada di `getlisttask`).
2. **Mulai dari Task 3 (`starts_at_poli`)**:
   - Untuk pasien yang melewati admisi (mis. pasien Mobile JKN tertentu), pengiriman Task 3 diizinkan ketika Task 1 belum ada di `sent`.
3. **Rentang Lookup Pembatalan**:
   - Ketika `tanggal1 == tanggal2`, `get_pending_cancellations()` memperluas jendela awal query menjadi `SUBDATE(tanggal1, INTERVAL 6 DAY)` sampai `tanggal2` agar pembatalan beberapa hari sebelumnya yang tertunda tetap terjaring.
4. **Pemisahan Event Error vs Skip**:
   - Pasien onsite yang belum memiliki `jadwal` atau mapping poli/dokter BPJS dicatat sebagai `sync_note` diagnostik agar terlihat di dashboard, lalu dilewati tanpa menggagalkan pasien lainnya.

---

## 3. Aturan Kalkulasi Waktu Task ID & Payload BPJS

### 3.1 Task 1 – Task 3 (Admisi & Mulai Tunggu Poli)

Variasi menit dihitung secara deterministik dari **karakter ke-14 (indeks 13)** pada `no_rawat` (format standar Khanza `YYYY/MM/DD/XXXXXX`; fallback `0` jika bukan digit):

| Alur | Task 1 (Mulai Tunggu Admisi) | Task 2 (Akhir Tunggu Admisi) | Task 3 (Mulai Tunggu Poli) |
| --- | --- | --- | --- |
| **Check-in Mobile JKN** | `validasi - (33 + (d14 % 7))` menit | `validasi - (18 + (d14 % 4))` menit | `validasi` |
| **Onsite / Non-JKN** | `base_dt - (38 + (d14 % 9))` menit | `base_dt - (13 + (d14 % 6))` menit | `base_dt = max(tgl_registrasi + jam_reg, tgl_registrasi + jam_mulai)` |

### 3.2 Task 4 – Task 7 & Task 99 (`_process_common_tasks`)

| Task ID | Deskripsi | Sumber Waktu Utama | Fallback |
| --- | --- | --- | --- |
| **Task 4** | Mulai pelayanan poli | `MIN(pemeriksaan_ralan.tgl_perawatan + jam_rawat)` | `mutasi_berkas.diterima` |
| **Task 5** | Selesai pelayanan poli | `mutasi_berkas.kembali` | `NOW()` database jika `reg_periksa.stts == 'Sudah'` (atau pada mode manual: kandidat `anchor + 5` menit) |
| **Task 6** | Validasi resep farmasi | `resep_obat.tgl_perawatan + jam` (khusus `status = 'ralan'`) | — *(Memicu `POST /antrean/farmasi/add` sebelum `updatewaktu` jika 4 digit akhir `no_resep` valid)* |
| **Task 7** | Penyerahan obat farmasi | `resep_obat.tgl_penyerahan + jam_penyerahan` (khusus `status = 'ralan'`) | — |
| **Task 99** | Pembatalan pelayanan | `referensi_mobilejkn_bpjs_batal.tanggalbatal` (Alur 1) atau `NOW()` jika `reg_periksa.stts == 'Batal'` | — |

### 3.3 Pengiriman Antrean Farmasi (`/antrean/farmasi/add`)

Saat Task 6 akan dikirim dan `resep_info` tersedia, `build_farmasi_payload()` mengekstrak **maksimal 4 digit angka terakhir** dari `no_resep` (`(\d{1,4})$`), mengecek keberadaan racikan pada `resep_dokter_racikan`, lalu mengirim `jenisresep` (`"Racikan"` atau `"Non Racikan"`). Jika `no_resep` tidak memiliki akhiran digit, langkah `/antrean/farmasi/add` dilewati dan Task 6 tetap dilanjutkan.

### 3.4 Pengiriman Antrean Non-JKN (`/antrean/add`)

Untuk registrasi onsite yang `kd_pj != kode_bpjs` (diambil dari `password_asuransi.kd_pj`) dan belum memiliki Task 1:
- `kodebooking` diisi `no_rawat`.
- `jenispasien` diisi `"NON JKN"`, `jeniskunjungan` diisi `3`, dan field identitas (`nomorkartu`, `nik`, `nohp`, `nomorreferensi`) diisi `"-"`.
- `estimasidilayani` dihitung dari `(tgl_registrasi + jam_mulai) + (no_reg * 5 menit)` dalam epoch milidetik.
- `kodedokter` dikonversi ke `int` apabila seluruh karakternya digit ASCII, atau dipertahankan sebagai `str` apabila alfanumerik.
- Respons BPJS `code == "200"` atau `"208"` (sudah terdaftar sebelumnya) dianggap sukses untuk melanjutkan pengiriman Task ID.

---

## 4. Klasifikasi Kroscek & Deteksi Timeline (`service_detector.py`)

Untuk membantu tim IT/RM memantau kesenjangan antara layanan klinis di Khanza dan pelaporan Task ID ke BPJS, `classify_queue_kroscek()` mengelompokkan setiap kunjungan ke salah satu status berikut:

| Status Kroscek | Kondisi Penentuan |
| --- | --- |
| `Batal (T99)` | Task `99` sudah terkirim di DB lokal. |
| `Batal RS (Belum T99)` | `reg_periksa.stts == 'Batal'` atau `referensi_mobilejkn_bpjs.status == 'Batal'`, namun Task `99` belum terkirim. |
| `Terlayani (Lengkap)` | Ada jejak klinis (`SOAP`, `Tindakan`, `Resep`, `Lab`, `Rad`, atau `Nota`), Task `1..5` lengkap, dan (jika ada resep) Task `6` & `7` lengkap. |
| `Terlayani (Farmasi Belum)` | Ada jejak klinis, Task `1..5` lengkap, ada resep di `resep_obat`, namun Task `6` atau `7` belum terkirim. |
| `Terlayani (Task Macet)` | Ada jejak klinis di RS, namun Task `1..5` belum lengkap. |
| `Klaim Sudah (Tanpa Jejak)` | Tidak ada jejak klinis, namun `reg_periksa.stts == 'Sudah'`. |
| `Task Ada (Tanpa Jejak)` | Tidak ada jejak klinis, namun salah satu Task `4..7` sudah tercatat terkirim. |
| `Belum Dilayani (Potensi Batal)` | Belum ada jejak klinis dan belum ada Task `4..7` terkirim. |

---

## 5. Autentikasi, Enkripsi & Dekripsi BPJS (`bpjs/auth.py`)

1. **Header Request (`build_headers`)**:
   - `x-cons-id`: Consumer ID BPJS
   - `x-timestamp`: Unix epoch detik UTC (`int(time.time())`)
   - `x-signature`: `Base64(HMAC-SHA256(key=secret_key, msg=f"{cons_id}&{utc}"))`
   - `user_key`: User Key Antrean RS
   - `Content-Type`: `application/json`
2. **Dekripsi Response (`decrypt_response`)**:
   - Kunci AES 256-bit diturunkan dari `SHA-256(f"{cons_id}{secret_key}{utc}")` (32 byte key, 16 byte pertama sebagai IV CBC).
   - Ciphertext Base64 didekripsi dengan AES-256-CBC, lalu unpadding PKCS7 (128-bit block).
   - Plaintext UTF-8 didekompresi menggunakan port Python murni dari `ApiBPJSLZString.decompressFromEncodedURIComponent` (`decompress_uri_encoded_lzstring`).

---

## 6. Model Konkurensi, Penjadwalan & Lifecycle

1. **Thread-Safety Database**:
   - `SyncRunner` menggunakan satu `DatabaseManager` yang seluruh akses kursornya diserialisasi dengan `threading.RLock()` via `session_cursor()`.
   - Setiap HTTP request FastAPI membuat koneksi terisolasi singkat via `_db_scope()` (untuk query) dan `closing(MobileJknClient(...))` (untuk HTTP client) agar thread pool web tidak pernah berbagi socket PyMySQL dengan background worker.
2. **Striped Task Locking (`_TASK_LOCKS`)**:
   - `MobileJknSyncEngine._execute_task_id` memakai 64 `threading.Lock` yang diindeks berdasarkan `hash(no_rawat) % 64`. Ini mencegah kondisi balap (*race condition*) apabila `SyncRunner` di background dan operator via `POST /api/manual/send` memproses `no_rawat` yang sama secara bersamaan.
3. **Penjadwalan & Daily Reset**:
   - Siklus otomatis dipicu ketika `(hour * 60 + minute) % interval_minutes == 0` dan `second == trigger_second`.
   - Reset tanggal harian (`tanggal1 = tanggal2 = today`) memiliki *catch-up window* 300 detik setelah `daily_reset_time` jika container sempat sibuk tepat pada detik target.
   - Saat container baru menyala melewati `daily_reset_time` hari itu, `_last_daily_reset_date` diinisialisasi ke tanggal hari berjalan agar rentang tanggal manual/awal tidak langsung di-overwrite sampai keesokan harinya.
4. **Server-Sent Events (`/api/events`)**:
   - Menggunakan generator async `EventSourceResponse` yang memeriksa perubahan `runner.state_seq` dengan `await asyncio.sleep(0.25)` sehingga tidak menahan thread pool AnyIO per tab browser yang terbuka.

---

## 7. Subsistem BPJS Aplicares (Ketersediaan Kamar)

- **Kredensial Terpisah**: `AplicaresConfig` (`aplicares.*` / `MJKN_APLICARES_*`) memakai `cons_id`, `secret_key`, `user_key`, `kode_ppk`, dan `base_url` yang independen dari kredensial Mobile JKN (`bpjs.*`).
- **Perhitungan Real-Time**: `MobileJknRepository.get_aplicares_rooms_with_live_counts()` menggabungkan `aplicare_ketersediaan_kamar`, `bangsal`, dan agregasi `kamar` (`statusdata = '1'`, `status = 'KOSONG'`) dalam satu query tanpa N+1 query.
- **Mode Gender Availability**:
  - `khanza_service` (default): menyamakan `tersediapria`, `tersediawanita`, dan `tersediapriawanita` dengan `tersedia` (sesuai perilaku `KhanzaHMSServiceAplicare`).
  - `mixed`: mengisi `tersediapria = 0`, `tersediawanita = 0`, dan `tersediapriawanita = tersedia`.
- **Sinkronisasi Otomatis & Manual**: Saat `aplicares.enabled = true`, `SyncRunner` menjalankan `run_aplicares_cycle()` sesuai `aplicares.sync_interval_minutes`, menyelaraskan `aplicare_ketersediaan_kamar` lokal (bila `update_local_table = true`), dan mengirim `POST /rest/bed/update/{kodeppk}` ke server BPJS.
