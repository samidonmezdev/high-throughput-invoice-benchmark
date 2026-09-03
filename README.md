# High-Throughput (1M Ops/Sec Target) Invoice Processing & Seeding

Ultra-high-throughput invoice ingestion, VAT calculation, and bulk status reconciliation engine connecting directly to PostgreSQL. Built with **hash partitioning**, streaming **`COPY` protocols**, and **single-pass set updates**.

Bu repository hem **Python** hem de **Go (Golang)** uygulamalarını içerir:
- [python/](file:///home/cytechnoware/Desktop/python-multi-process/python): Python 3.10+, `multiprocessing`, `psycopg` v3 streaming `COPY`.
- [go/](file:///home/cytechnoware/Desktop/python-multi-process/go): Go 1.24+, `goroutines`, `pgx/v5` native `CopyFrom`.

---

## Proje Yapısı

```text
python-multi-process/
├── python/                     # Python Uygulaması
│   ├── src/
│   │   ├── config.py
│   │   ├── db.py
│   │   ├── utils.py
│   │   ├── seed.py
│   │   └── processor.py
│   ├── tests/
│   ├── sql/
│   ├── requirements.txt
│   ├── pytest.ini
│   └── .env.example
├── go/                         # Go (Golang) Uygulaması
│   ├── cmd/
│   │   ├── seed/main.go        # Yüksek hızlı seeder CLI
│   │   └── processor/main.go   # Partition-parallel processor CLI
│   ├── pkg/
│   │   ├── config/
│   │   ├── db/
│   │   └── invoices/
│   ├── go.mod
│   ├── go.sum
│   └── README.md
├── sql/                        # Ortak Veritabanı Şemaları & Tuning
│   ├── schema.sql
│   └── tune_postgres.sql
└── README.md
```

---

## Mimari Özellikler

1. **Declarative Hash Partitioning (`PARTITION BY HASH (id)`):**
   - Ana `invoices` tablosu 16–32 fiziksel alt tabloya (`invoices_p0` .. `invoices_p15`) bölünür.
   - Sayfa arabelleği (page buffer) kilitlenmelerini, disk I/O'sunu ve autovacuum yükünü birden fazla tabloya yayar.

2. **Streaming `COPY` Ingestion:**
   - **Python:** Worker süreçleri bellek içinde TSV oluşturup `psycopg` streaming `COPY FROM STDIN` ile aktarır.
   - **Go:** Goroutine'ler RAM'de batch oluşturup `pgx/v5` native binary/streaming `CopyFrom` ile aktarır.
   - Klasik SQL `INSERT` ayrıştırma (parsing) ve round-trip maliyetini tamamen ortadan kaldırır.

3. **Partition-Parallel Stream Processing:**
   - Her partition için server-side cursor (`NO SCROLL CURSOR`) ile bellek dostu akış.
   - Kalem bazlı KDV (%1, %10, %20) ve fatura tutarı tutarlılık kontrolü RAM'de yapılır.
   - Sonuçlar geçici tabloya (`TEMP TABLE`) stream edilip tek seferlik set-based join `UPDATE ... FROM temp_table` ile güncellenir.

---

## Hızlı Başlangıç

### Ortak PostgreSQL Tuning (İsteğe Bağlı - Yüksek Performans İçin)
```bash
psql -h localhost -U postgres -d invoicedb -f sql/tune_postgres.sql
```

---

### 1. Python Uygulaması

```bash
cd python

# Sanal ortam ve bağımlılıklar
python3 -m venv ../.venv
source ../.venv/bin/activate
pip install -r requirements.txt

# Seeding (Fatura üretme ve yükleme)
python -m src.seed --drop-schema --total 1000000 --workers 8 --batch-size 25000 --defer-indexes

# Processing (KDV doğrulama ve güncelleme)
python -m src.processor --workers 8 --batch-size 10000

# Testler
pytest -v
```

---

### 2. Go (Golang) Uygulaması

```bash
cd go

# Derleme
go build -o bin/seed ./cmd/seed
go build -o bin/processor ./cmd/processor

# Seeding (Fatura üretme ve yükleme)
./bin/seed -drop-schema -total 1000000 -workers 8 -batch 25000 -defer-indexes

# Processing (KDV doğrulama ve güncelleme)
./bin/processor -workers 8 -batch 10000

# Testler
go test -v ./...
```

---

## SQL Doğrulama ve İzleme

### Partition Veri Dağılımını Kontrol Etme
```sql
SELECT
    tableoid::regclass AS partition_name,
    count(*) AS row_count
FROM invoices
GROUP BY tableoid
ORDER BY tableoid::regclass::text;
```

### Durum Dağılımını Kontrol Etme
```sql
SELECT
    status,
    count(*),
    sum(total_amount) AS sum_total,
    sum(net_amount) AS sum_net,
    sum(tax_amount) AS sum_tax
FROM invoices
GROUP BY status;
```

---

## 📈 Grafana ile Canlı İzleme ve Go vs Python Karşılaştırması

Hem Python hem de Go motorları her `seed` ve `processor` çalıştırmasında elde ettikleri süre, ortalama ops/sn ve worker metriklerini `benchmark_runs` tablosuna otomatik olarak kaydeder.

### 1. Grafana'yı Başlatma

```bash
docker compose -f monitoring/docker-compose.yml up -d
```

### 2. Dashboard'a Erişim

- Tarayıcınızda açın: **`http://localhost:3000`**
- Giriş formu kapalıdır; doğrudan yönetici yetkisiyle dashboard açılır.
- Hazır dashboard: **`Invoice System - Go vs Python Benchmark & Live Monitor`**

### 3. Dashboard İçeriği

- **Go vs Python Seeder Hızı (Ops/sec):** İki dilin veri basma hızlarının yan yana karşılaştırması.
- **Go vs Python Processor Hızı (Ops/sec):** İki dilin hesaplama ve güncelleme hızlarının yan yana karşılaştırması.
- **İşlem Süresi (Saniye):** 1 milyon fatura için geçen süre (Go vs Python).
- **Benchmark Geçmişi Tablosu:** Geçmiş tüm çalıştırmaların dil, aşama, worker, batch ve ops/sn bazlı dökümü.
- **Canlı Veritabanı Durumu:** Anlık `PROCESSED`, `PENDING`, `MISMATCH_FLAGGED` sayıları ve 16 partition arasındaki hash dağılım dengesi.

