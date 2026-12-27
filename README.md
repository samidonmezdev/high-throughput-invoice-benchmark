# High-Throughput (1M Ops/Sec Target) Invoice Processing & Seeding

Ultra-high-throughput invoice ingestion, VAT calculation, and bulk status reconciliation engine connecting directly to PostgreSQL. Built with **hash partitioning**, streaming **`COPY` protocols**, and **single-pass set updates**.

Bu repository **Python**, **Go (Golang)** ve **Rust (v1 / v2 Ultra / v3 Apex)** uygulamalarını içerir:
- [python/](python/): Python 3.10+, `multiprocessing`, `psycopg` v3 streaming `COPY`.
- [go/](go/): Go 1.24+, `goroutines`, `pgx/v5` native `CopyFrom`.
- [rust/](rust/): Rust (OS threads, `postgres` raw TSV `copy_in`; v2 Ultra & v3 Apex sürümlerinde `mimalloc`, `fastrand`, `itoa`, buffer reuse ve `rust/.cargo/config.toml` ile `-C target-cpu=native` optimizasyonları).

---

## Proje Yapısı

```text
high-throughput-invoice-benchmark/
├── benchmark_runner.py         # Çoklu motor otomatik benchmark orkestratörü CLI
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
├── rust/                       # Rust Uygulaması (v1, v2 Ultra, v3 Apex)
│   ├── .cargo/config.toml      # -C target-cpu=native derleme ayarı
│   ├── src/
│   │   ├── bin/
│   │   │   ├── seed.rs / processor.rs
│   │   │   ├── seed_v2.rs / processor_v2.rs
│   │   │   └── seed_v3.rs / processor_v3.rs
│   │   ├── config.rs
│   │   ├── db.rs
│   │   ├── invoices.rs / invoices_v2.rs / invoices_v3.rs
│   │   └── tracker.rs
│   ├── tests/
│   ├── Cargo.toml
│   ├── Cargo.lock
│   └── README.md
├── monitoring/                 # Docker PostgreSQL & Grafana izleme yığını
│   ├── docker-compose.yml
│   └── grafana/
├── sql/                        # Ortak Veritabanı Şemaları & Tuning
│   ├── schema.sql
│   └── tune_postgres.sql
├── docs/                       # Tasarım dokümanları ve uygulama planları
├── LICENSE                     # MIT Lisansı
└── README.md
```

---

## Mimari Özellikler

1. **Declarative Hash Partitioning (`PARTITION BY HASH (id)`):**
   - Ana `invoices` tablosu 16–32 fiziksel alt tabloya (`invoices_p0` .. `invoices_p15`) bölünür.
   - Sayfa arabelleği (page buffer) kilitlenmelerini, disk I/O'sunu ve autovacuum yükünü birden fazla tabloya yayar.

2. **Streaming `COPY` Ingestion:**
   - **Python:** Worker süreçleri bellek içinde TSV oluşturup (`os.urandom` hex + compact JSON) `psycopg` streaming `COPY FROM STDIN` ile aktarır.
   - **Go:** Goroutine'ler RAM'de batch oluşturup `pgx/v5` native binary/streaming `CopyFrom` ile aktarır.
   - **Rust (v1 / v2 Ultra / v3 Apex):** Native OS thread'ler `postgres::Client::copy_in` ile ham TSV akışı gönderir. v2 ve v3 sürümlerinde `mimalloc`, `fastrand`, `itoa`, sıfır/düşük tahsisli buffer yeniden kullanımı ve `-C target-cpu=native` (`rust/.cargo/config.toml`) uygulanır.
   - Klasik SQL `INSERT` ayrıştırma (parsing) ve round-trip maliyetini tamamen ortadan kaldırır.

3. **Partition-Parallel Stream Processing:**
   - Her partition için server-side cursor (`NO SCROLL CURSOR`) ile bellek dostu akış.
   - Kalem bazlı KDV (%1, %10, %20) ve fatura tutarı tutarlılık kontrolü RAM'de yapılır.
   - Sonuçlar geçici tabloya (`TEMP TABLE`) stream edilip tek seferlik set-based join `UPDATE ... FROM temp_table` ile güncellenir.

4. **Kaynak İzleme ve CPU Sınırlama:**
   - Peak RSS (MB) ve CPU % değerleri `benchmark_runs` tablosuna kaydedilir; `--max-cpus` ile Linux CPU affinity kısıtlaması uygulanabilir.

---

## Hızlı Başlangıç

### Ortak Yapılandırma ve PostgreSQL Tuning

Kök dizindeki `.env.example` dosyasını `.env` olarak kopyalayıp bağlantı bilgilerinizi ayarlayın:

```bash
cp .env.example .env
```

> **Not:** `monitoring/docker-compose.yml` PostgreSQL'i **`5433`** portundan yayınlar. Docker yığınını kullanıyorsanız `.env` içinde `POSTGRES_PORT=5433` olarak ayarlayın.

Mevcut bir PostgreSQL örneğini yüksek performans için ayarlamak isterseniz (isteğe bağlı):

```bash
psql -h localhost -U postgres -d invoicedb -f sql/tune_postgres.sql
```

---

### Birleşik Benchmark Orkestratörü (`benchmark_runner.py`)

Tüm motorları sıralı olarak çalıştırıp veritabanı doğruluğunu kontrol etmek ve karşılaştırma tablosu almak için:

```bash
python3 benchmark_runner.py \
  --engines rust,rust_v2,rust_v3,go,python \
  --total 1000000 \
  --workers 8 \
  --seed-batch 25000 \
  --process-batch 10000
```

İsteğe bağlı olarak `--max-cpus <N>` ile çekirdek kısıtı verebilir ve `--rebuild` ile Go/Rust ikililerini yeniden derleyebilirsiniz.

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

### 3. Rust Uygulaması (v1 / v2 Ultra / v3 Apex)

```bash
cd rust

# Release modda tüm ikilileri derleme (v1, v2, v3)
cargo build --release
mkdir -p bin
cp target/release/seed target/release/processor \
   target/release/seed_v2 target/release/processor_v2 \
   target/release/seed_v3 target/release/processor_v3 bin/

# Seeding (örnek: v1 veya v2/v3 için seed_v2 / seed_v3)
./bin/seed --drop-schema --total 1000000 --workers 8 --batch-size 25000 --defer-indexes

# Processing (örnek: v1 veya v2/v3 için processor_v2 / processor_v3)
./bin/processor --workers 8 --batch-size 10000

# Testler
cargo test
```

> **Not:** `rust/.cargo/config.toml` dosyası `target-cpu=native` bayrağını etkinleştirir. İkilileri farklı bir CPU mimarisine taşıyacorsanız bu ayarı kaldırın veya hedef mimariye göre derleyin.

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

## 📈 Docker / Grafana ile Canlı İzleme ve Karşılaştırma

Rust (v1 / v2 / v3), Go ve Python motorlarının tümü her `seed` ve `processor` çalıştırmasında elde ettikleri süre, ortalama ops/sn, worker ve kaynak kullanım (Peak RSS MB / CPU %) metriklerini `benchmark_runs` tablosuna otomatik olarak kaydeder.

### 1. PostgreSQL ve Grafana Yığınını Başlatma

```bash
docker compose -f monitoring/docker-compose.yml up -d
```

- **PostgreSQL:** `localhost:5433` (`.env` dosyasında `POSTGRES_PORT=5433` ayarlayın).
- **Grafana:** `http://localhost:3000`

> **Uyarı:** `monitoring/docker-compose.yml` içindeki PostgreSQL ayarları (`shared_buffers=8GB`, `fsync=off`, `synchronous_commit=off`, `autovacuum=off`, `wal_level=minimal`) **yalnızca yerel benchmark amaçlıdır**; üretim ortamında kesinlikle kullanmayın. Daha düşük RAM'e sahip makinelerde `shared_buffers` ve `effective_cache_size` değerlerini sisteminize göre düşürün.

### 2. Dashboard'a Erişim

- Tarayıcınızda açın: **`http://localhost:3000`**
- Giriş formu kapalıdır; doğrudan yönetici yetkisiyle dashboard açılır.
- Dashboard: **Rust, Go ve Python** seeder/processor hızları (ops/sn), işlem süreleri, ilerleme göstergesi, zaman serisi trendleri, Peak RSS/CPU takibi (`--max-cpus`), benchmark geçmişi ve 16 partition arasındaki dağılım dengesi.

---

## Lisans

Bu proje [MIT Lisansı](LICENSE) ile lisanslanmıştır.

