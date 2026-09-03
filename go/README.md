# High-Throughput Invoice Processing & Seeding (Go Engine)

Yüksek verimli fatura üretme (seed) ve KDV/tutar doğrulama motorunun Go (Golang) uygulaması.

---

## Mimari Özellikler

1. **`pgx/v5` Native `CopyFrom`:**
   - Go doğrudan PostgreSQL binary/streaming protokolünü kullanarak `invoices` tablosuna sıfır SQL parse yüküyle veri aktarır.
2. **Goroutine Worker Havuzu:**
   - Çok çekirdekli sistemlerde hafif goroutine'ler ile paralel üretim ve stream aktarımı.
3. **Partition-Parallel Stream Processing:**
   - Her partition için server-side cursor (`NO SCROLL CURSOR`) ile bellek dostu akış.
   - Bellek içinde hızlı KDV hesaplama ve geçici tablo (`TEMP TABLE`) + tek sorguda set-based `UPDATE ... FROM` ile güncelleme.

---

## Kurulum ve Derleme

### Gereksinimler
- Go 1.24+
- PostgreSQL 14+

### Derleme

```bash
cd go
go build -o bin/seed ./cmd/seed
go build -o bin/processor ./cmd/processor
```

---

## Çalıştırma

### 1. Seeder (Fatura Üretme ve Yükleme)

1,000,000 faturayı 16 partition'a dağıtarak yüklemek için:

```bash
cd go
./bin/seed -drop-schema -total 1000000 -workers 8 -batch 25000 -defer-indexes
```

Parametreler:
- `-total`: Üretilecek toplam fatura adedi (varsayılan: 1,000,000)
- `-workers`: Eşzamanlı goroutine sayısı (varsayılan: CPU çekirdek sayısı)
- `-batch`: Her `CopyFrom` çağrısındaki fatura sayısı (varsayılan: 25,000)
- `-drop-schema`: Tabloları ve partition'ları sıfırdan oluşturur
- `-defer-indexes`: İkincil indeksleri yükleme bittikten sonra eşzamanlı olarak oluşturur

### 2. Processor (KDV ve Tutar Doğrulama Motoru)

Bekleyen (`PENDING`) faturaları işleyip güncellemek için:

```bash
cd go
./bin/processor -workers 8 -batch 10000
```

Parametreler:
- `-workers`: Paralel partition işleyici goroutine sayısı
- `-batch`: Cursor fetch ve toplu güncelleme blok boyutu (varsayılan: 10,000)

---

## Testler

Birim testlerini çalıştırmak için:

```bash
cd go
go test -v ./...
```
