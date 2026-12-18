# Lấy dữ liệu

## 1. Nguồn

| Mục | Nội dung |
|---|---|
| Tên bộ dữ liệu | Consumer Complaint Database |
| Đơn vị công bố | Consumer Financial Protection Bureau (CFPB), Hoa Kỳ |
| Trang gốc | https://www.consumerfinance.gov/data-research/consumer-complaints/ |
| Đường dẫn tải | https://files.consumerfinance.gov/ccdb/complaints.csv.zip |
| Giấy phép | Dữ liệu công khai của chính phủ Hoa Kỳ (U.S. Government Work, phạm vi công cộng), được phép tải và sử dụng lại. CFPB lưu ý khiếu nại là lời kể của người tiêu dùng, chưa được xác minh, và cơ sở dữ liệu không phải mẫu thống kê đại diện. |
| Thật hay mô phỏng | Dữ liệu thật |
| Ngày tải | 11/11/2026 |

## 2. Tệp đã tải

| Tệp | Dung lượng | Ghi chú |
|---|---|---|
| `complaints.csv.zip` (tệp tải về) | 364.600.401 byte (khoảng 365 MB) | bản nén gốc từ CFPB |
| `complaints.csv` (giải nén từ `complaints.csv.zip`) | 5.770.986.121 byte (khoảng 5,77 GB) | 15 cột, 19.028.339 dòng dữ liệu (không tính dòng tiêu đề), ngày nhận từ 2011-12-01 đến 2026-11-09 |

Đề tài ghi khoảng 17,7 triệu khiếu nại; bản tải ngày 10/11/2026 có 19.028.339 dòng vì CFPB cập nhật hằng ngày.

Các cột: Date received, Product, Sub-product, Issue, Sub-issue, Company public response, Company, State, ZIP code, Tags, Submitted via, Date sent to company, Company response to consumer, Timely response?, Complaint ID. Đề tài chỉ dùng 5 cột: `Complaint ID`, `Date received`, `Date sent to company`, `Submitted via`, `Product`.

## 3. Lệnh tải và giải nén (Linux)

```bash
mkdir -p du_lieu_goc
wget -O du_lieu_goc/complaints.csv.zip https://files.consumerfinance.gov/ccdb/complaints.csv.zip
unzip -o du_lieu_goc/complaints.csv.zip -d du_lieu_goc/
ls -l du_lieu_goc/
```

Thư mục `du_lieu_goc/` chứa dữ liệu gốc và **không nộp kèm bài**.

## 4. Cắt phần dữ liệu

**Cho notebook (một tháng: khiếu nại nhận trong tháng 09/2025):** ô đầu tiên của Mục 1 trong notebook (Ô 1a) tự chuyển `complaints.csv` vào `du_lieu_goc/` và cắt các dòng có `Date received` thuộc tháng 2025-09 ra tệp `du_lieu_goc/thang_2025_09.csv` (chỉ cắt một lần). Đoạn cắt cốt lõi (đọc bằng module `csv` nên an toàn với trường có dấu phẩy trong ngoặc kép):

```python
import csv
with open("du_lieu_goc/complaints.csv", newline="", encoding="utf-8") as f, \
     open("du_lieu_goc/thang_2025_09.csv", "w", newline="", encoding="utf-8") as g:
    r, w = csv.reader(f), csv.writer(g, lineterminator="\n")
    w.writerow(next(r))
    for dong in r:
        if dong[0][:7] == "2025-09":
            w.writerow(dong)
```

Kết quả: đọc 19.028.339 dòng, ghi 503.847 dòng của tháng 2025-09 (khoảng 155 MB). Lý do chọn tháng 09/2025: tháng đầy đủ, gần đây (quy mô và cơ cấu kênh giống hiện tại), và đã cách ngày tải hơn 365 ngày nên mọi khiếu nại có độ trễ dưới ngưỡng ngoại lai 365 ngày đều đã kịp được chuyển và công bố.

**Cho job chính:** toàn bộ `du_lieu_goc/complaints.csv` (19.028.339 dòng). Job tự chọn 5 cột cần dùng, ghi sang Parquet phân vùng theo năm rồi nạp và làm sạch từng năm. Chạy trong thư mục dự án, sau khi bật môi trường Python có PySpark:

```bash
spark-submit --master local[2] --driver-memory 2g project_bigdata_job.py \
    --vao du_lieu_goc/complaints.csv --ra ket_qua_job 2>&1 | tee nhat_ky/job_chinh.log
```

Kết quả lần chạy chính thức: 19.021.048 dòng sạch (loại 7.050 dòng độ trễ âm và 241 dòng độ trễ trên 365 ngày), thời gian chạy khoảng 3 phút trên máy ảo 4 vCPU, 8 GB RAM.

## 5. Tệp mẫu nộp kèm

`mau_1000_dong.csv`: 1.000 dòng đầu của bảng dữ liệu chính sau làm sạch (bảng `sach` của notebook, sắp theo ngày nhận rồi mã khiếu nại), do ô 2e của notebook ghi ra.
