# -*- coding: utf-8 -*-
"""
Project Big Data - Job chính
Đề tài: Thời gian chuyển khiếu nại tới công ty (CFPB Consumer Complaint Database)

Việc của job (toàn bộ dữ liệu, nạp từng năm):
  B1. Đọc complaints.csv với schema tường minh, CHỈ giữ mã khiếu nại, hai cột ngày,
      kênh gửi và sản phẩm; ghi một lần sang Parquet phân vùng theo năm (vùng tạm).
  B2. Nạp lại TỪNG NĂM từ Parquet (partition pruning), làm sạch nhiều lớp lỗi,
      in bảng đối chiếu số dòng từng lớp cho từng năm, ghi bảng sạch theo năm.
  B3. Kiểm chứng toàn cục (trùng mã giữa các năm, miền giá trị độ trễ).
  B4. Tổng hợp: tháng x kênh x nhóm sản phẩm, chuỗi ngày, chuỗi tháng và tương quan
      giữa số khiếu nại và thời gian chuyển.

Chạy (ví dụ):
  spark-submit --master local[2] --driver-memory 2g project_bigdata_job.py \
      --vao du_lieu_goc/complaints.csv --ra ket_qua_job 2>&1 | tee nhat_ky/job_chinh.log
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F, types as T

COT_GOC = ["Date received", "Product", "Sub-product", "Issue", "Sub-issue",
           "Company public response", "Company", "State", "ZIP code", "Tags",
           "Submitted via", "Date sent to company", "Company response to consumer",
           "Timely response?", "Complaint ID"]

# Tên sản phẩm của CFPB đổi qua các năm (2017, 2022...): gom về nhóm thống nhất.
NHOM_SP = {
    "Credit reporting or other personal consumer reports": "Báo cáo tín dụng",
    "Credit reporting, credit repair services, or other personal consumer reports": "Báo cáo tín dụng",
    "Credit reporting": "Báo cáo tín dụng",
    "Debt collection": "Thu hồi nợ",
    "Mortgage": "Vay thế chấp",
    "Checking or savings account": "Tài khoản ngân hàng",
    "Bank account or service": "Tài khoản ngân hàng",
    "Credit card or prepaid card": "Thẻ tín dụng, trả trước",
    "Credit card": "Thẻ tín dụng, trả trước",
    "Prepaid card": "Thẻ tín dụng, trả trước",
    "Money transfer, virtual currency, or money service": "Chuyển tiền",
    "Money transfers": "Chuyển tiền",
    "Virtual currency": "Chuyển tiền",
    "Student loan": "Vay sinh viên",
    "Vehicle loan or lease": "Vay mua xe, tiêu dùng",
    "Consumer Loan": "Vay mua xe, tiêu dùng",
    "Payday loan, title loan, personal loan, or advance loan": "Vay ngắn hạn, cá nhân",
    "Payday loan, title loan, or personal loan": "Vay ngắn hạn, cá nhân",
    "Payday loan": "Vay ngắn hạn, cá nhân",
    "Debt or credit management": "Quản lý nợ",
    "Other financial service": "Khác",
}

# Thứ tự lớp lỗi: một dòng được gán lý do của lớp ĐẦU TIÊN nó vi phạm.
LOP_LOI = [
    ("1_dong_hong",        "Mã khiếu nại không đọc được (dòng hỏng cấu trúc)"),
    ("2_kenh_sp_trong",    "Kênh gửi hoặc sản phẩm trống"),
    ("3_ngay_nhan_loi",    "Ngày nhận không đọc được"),
    ("4_ngay_chuyen_loi",  "Ngày chuyển không đọc được"),
    ("5_ngoai_pham_vi",    "Ngày nhận ngoài phạm vi (trước 2011-12-01 hoặc sau ngày tải)"),
    ("6_tre_am",           "Ngày chuyển sớm hơn ngày nhận (độ trễ âm)"),
    ("7_tre_qua_nguong",   "Độ trễ vượt ngưỡng ngoại lai"),
]


def in_dong(*noi_dung):
    print(*noi_dung, flush=True)


def dung_luong(duong_dan):
    """Tổng dung lượng (byte) của một tệp hoặc cả thư mục."""
    if os.path.isfile(duong_dan):
        return os.path.getsize(duong_dan)
    tong = 0
    for goc, _, tep in os.walk(duong_dan):
        for t in tep:
            tong += os.path.getsize(os.path.join(goc, t))
    return tong


def ghi_csv_nho(df, duong_dan):
    """Ghi bảng ĐÃ TỔNG HỢP (nhỏ) thành một tệp CSV duy nhất."""
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(duong_dan)


def lam_sach_co_ly_do(df, nguong_tre, ngay_tai):
    """Thêm cột chuẩn hóa và cột ly_do (lớp lỗi đầu tiên gặp phải, hoặc 'hop_le')."""
    ban_do = F.create_map(*[F.lit(x) for kv in NHOM_SP.items() for x in kv])
    d = (df
         .withColumn("ma_kn", F.col("ma_kn_txt").cast("long"))
         .withColumn("kenh", F.when(F.trim("kenh_txt") != "", F.trim("kenh_txt")))
         .withColumn("san_pham", F.when(F.trim("san_pham_txt") != "", F.trim("san_pham_txt")))
         .withColumn("ngay_nhan", F.to_date("ngay_nhan_txt", "yyyy-MM-dd"))
         .withColumn("ngay_chuyen", F.to_date("ngay_chuyen_txt", "yyyy-MM-dd"))
         .withColumn("tre_ngay", F.datediff("ngay_chuyen", "ngay_nhan"))
         .withColumn("nhom_sp", F.coalesce(ban_do[F.col("san_pham")], F.lit("Khác"))))
    ly_do = (F.when(F.col("ma_kn").isNull(), "1_dong_hong")
              .when(F.col("kenh").isNull() | F.col("san_pham").isNull(), "2_kenh_sp_trong")
              .when(F.col("ngay_nhan").isNull(), "3_ngay_nhan_loi")
              .when(F.col("ngay_chuyen").isNull(), "4_ngay_chuyen_loi")
              .when((F.col("ngay_nhan") < F.lit("2011-12-01").cast("date"))
                    | (F.col("ngay_nhan") > F.lit(ngay_tai).cast("date")), "5_ngoai_pham_vi")
              .when(F.col("tre_ngay") < 0, "6_tre_am")
              .when(F.col("tre_ngay") > nguong_tre, "7_tre_qua_nguong")
              .otherwise("hop_le"))
    return d.withColumn("ly_do", ly_do)


def main():
    ts = argparse.ArgumentParser(description="Project Big Data - job chính")
    ts.add_argument("--vao", required=True, help="đường dẫn complaints.csv")
    ts.add_argument("--ra", required=True, help="thư mục kết quả")
    ts.add_argument("--nguong-tre", type=int, default=365, help="ngưỡng ngoại lai (ngày)")
    ts.add_argument("--ngay-tai", default="2026-11-11", help="ngày tải dữ liệu yyyy-MM-dd")
    ts.add_argument("--so-partition", type=int, default=8, help="spark.sql.shuffle.partitions")
    ts.add_argument("--giu-vung-tam", action="store_true", help="không xóa Parquet tạm sau khi chạy")
    a = ts.parse_args()

    t_bat_dau = time.time()
    spark = (SparkSession.builder
             .appName("project_bigdata")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", str(a.so_partition))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    in_dong("=" * 78)
    in_dong(f"PROJECT BIG DATA - JOB CHÍNH | Spark {spark.version} | master={spark.sparkContext.master}")
    in_dong(f"Ứng dụng: {spark.sparkContext.appName} | Python {sys.version.split()[0]}")
    in_dong(f"Tham số: vao={a.vao} | ra={a.ra} | nguong_tre={a.nguong_tre} | "
            f"ngay_tai={a.ngay_tai} | shuffle.partitions={a.so_partition}")
    in_dong("=" * 78)

    vung_tam = os.path.join(a.ra, "tam_theo_nam.parquet")
    thu_muc_sach = os.path.join(a.ra, "sach_theo_nam.parquet")

    # ------------------------------------------------------------------ B1
    t0 = time.time()
    schema_goc = T.StructType([T.StructField(c, T.StringType(), True) for c in COT_GOC])
    tho = (spark.read.csv(a.vao, header=True, schema=schema_goc, escape='"')
           .select(F.col("Complaint ID").alias("ma_kn_txt"),
                   F.col("Date received").alias("ngay_nhan_txt"),
                   F.col("Date sent to company").alias("ngay_chuyen_txt"),
                   F.col("Submitted via").alias("kenh_txt"),
                   F.col("Product").alias("san_pham_txt"))
           .withColumn("nam", F.substring("ngay_nhan_txt", 1, 4)))
    tho.write.mode("overwrite").partitionBy("nam").parquet(vung_tam)
    t_b1 = time.time() - t0
    dl_csv, dl_pq = dung_luong(a.vao), dung_luong(vung_tam)
    in_dong(f"\n[B1] CSV -> Parquet theo năm (5 cột): {t_b1:,.1f} s")
    in_dong(f"     Dung lượng CSV gốc (15 cột): {dl_csv / 1e9:,.2f} GB | "
            f"Parquet 5 cột: {dl_pq / 1e6:,.1f} MB | tỷ lệ {dl_pq / dl_csv * 100:.1f}%")

    # Đo cùng một phép đếm trên hai định dạng (bằng chứng chọn Parquet)
    t0 = time.time(); n_csv = spark.read.csv(a.vao, header=True, schema=schema_goc, escape='"').count()
    t_dem_csv = time.time() - t0
    t0 = time.time(); n_tho = spark.read.parquet(vung_tam).count()
    t_dem_pq = time.time() - t0
    in_dong(f"     Đếm dòng trên CSV: {n_csv:,d} dòng, {t_dem_csv:,.1f} s | "
            f"trên Parquet: {n_tho:,d} dòng, {t_dem_pq:,.1f} s")
    if n_csv != n_tho:
        in_dong("     CẢNH BÁO: số dòng CSV và Parquet lệch nhau!")

    so_dong_nam = {r["nam"]: r["count"] for r in
                   spark.read.parquet(vung_tam).groupBy("nam").count().collect()}  # <= 20 dòng
    cac_nam = sorted(so_dong_nam, key=lambda x: str(x))
    in_dong(f"     Số năm: {len(cac_nam)} | {', '.join(f'{n}:{so_dong_nam[n]:,d}' for n in cac_nam)}")

    # ------------------------------------------------------------------ B2
    in_dong(f"\n[B2] Làm sạch TỪNG NĂM (ngưỡng ngoại lai {a.nguong_tre} ngày)")
    tieu_de = ["Năm", "Thô"] + [k.split("_", 1)[0] for k, _ in LOP_LOI] + ["8", "Sạch", "s"]
    in_dong("     Cột 1..7 = số dòng bị loại ở từng lớp lỗi, cột 8 = trùng mã khiếu nại")
    for k, mo_ta in LOP_LOI:
        in_dong(f"       {k.split('_', 1)[0]}: {mo_ta}")
    in_dong("       8: Trùng mã khiếu nại (giữ một bản)")
    in_dong("     " + " ".join(f"{c:>10s}" for c in tieu_de))

    bang_doi_chieu = []
    tong = {k: 0 for k, _ in LOP_LOI}
    tong.update({"tho": 0, "trung": 0, "sach": 0})
    for nam in cac_nam:
        t0 = time.time()
        dk_nam = F.col("nam").isNull() if nam is None else (F.col("nam") == nam)
        theo_nam = spark.read.parquet(vung_tam).filter(dk_nam)  # chỉ chạm thư mục nam=...
        tinh = lam_sach_co_ly_do(theo_nam, a.nguong_tre, a.ngay_tai).cache()
        dem = {r["ly_do"]: r["count"] for r in tinh.groupBy("ly_do").count().collect()}
        sach = (tinh.filter(F.col("ly_do") == "hop_le")
                    .dropDuplicates(["ma_kn"])
                    .select("ma_kn", "ngay_nhan", "ngay_chuyen", "tre_ngay", "kenh", "san_pham", "nhom_sp"))
        ten_nam = str(nam) if nam is not None else "khong_ro"
        sach.write.mode("overwrite").parquet(os.path.join(thu_muc_sach, f"nam={ten_nam}"))
        tinh.unpersist()
        n_sach = spark.read.parquet(os.path.join(thu_muc_sach, f"nam={ten_nam}")).count()
        n_tho_nam = sum(dem.values())
        n_trung = dem.get("hop_le", 0) - n_sach
        dong = [ten_nam, n_tho_nam] + [dem.get(k, 0) for k, _ in LOP_LOI] + [n_trung, n_sach]
        bang_doi_chieu.append(dong)
        tong["tho"] += n_tho_nam; tong["trung"] += n_trung; tong["sach"] += n_sach
        for k, _ in LOP_LOI:
            tong[k] += dem.get(k, 0)
        in_dong("     " + f"{ten_nam:>10s} " + " ".join(f"{v:>10,d}" for v in dong[1:])
                + f" {time.time() - t0:>10.1f}")
        assert n_tho_nam == so_dong_nam[nam], "Tổng các lớp không khớp số dòng thô của năm"

    dong_tong = ["TONG", tong["tho"]] + [tong[k] for k, _ in LOP_LOI] + [tong["trung"], tong["sach"]]
    bang_doi_chieu.append(dong_tong)
    in_dong("     " + f"{'TONG':>10s} " + " ".join(f"{v:>10,d}" for v in dong_tong[1:]))
    in_dong(f"     Kiểm tra cân đối: thô {tong['tho']:,d} = loại "
            f"{tong['tho'] - tong['sach']:,d} + sạch {tong['sach']:,d} -> "
            f"{'KHỚP' if tong['tho'] == n_tho else 'LỆCH'} với số dòng đọc được {n_tho:,d}")
    schema_dc = T.StructType([T.StructField("nam", T.StringType())] +
                             [T.StructField(c, T.LongType()) for c in
                              ["tho"] + [k for k, _ in LOP_LOI] + ["8_trung_ma", "sach"]])
    ghi_csv_nho(spark.createDataFrame(bang_doi_chieu, schema_dc), os.path.join(a.ra, "bang_doi_chieu_csv"))

    # ------------------------------------------------------------------ B3
    t0 = time.time()
    sach_all = spark.read.parquet(thu_muc_sach)
    kiem = sach_all.agg(F.count("*").alias("n"), F.countDistinct("ma_kn").alias("n_ma"),
                        F.min("ngay_nhan").alias("ngay_min"), F.max("ngay_nhan").alias("ngay_max"),
                        F.min("tre_ngay").alias("tre_min"), F.max("tre_ngay").alias("tre_max"),
                        F.avg("tre_ngay").alias("tre_tb")).first()
    in_dong(f"\n[B3] Kiểm chứng bảng sạch toàn bộ ({time.time() - t0:,.1f} s)")
    in_dong(f"     Số dòng: {kiem['n']:,d} | mã khác nhau: {kiem['n_ma']:,d} | "
            f"trùng giữa các năm: {kiem['n'] - kiem['n_ma']:,d}")
    in_dong(f"     Ngày nhận: {kiem['ngay_min']} -> {kiem['ngay_max']} | "
            f"độ trễ: {kiem['tre_min']} -> {kiem['tre_max']} ngày | bình quân chung {kiem['tre_tb']:.4f} ngày")
    in_dong(f"     Dung lượng bảng sạch Parquet: {dung_luong(thu_muc_sach) / 1e6:,.1f} MB")

    # ------------------------------------------------------------------ B4
    t0 = time.time()
    sach_all = sach_all.withColumn("thang", F.date_format("ngay_nhan", "yyyy-MM"))
    tong_hop = (sach_all.groupBy("thang", "kenh", "nhom_sp")
                .agg(F.count("*").alias("so_kn"),
                     F.round(F.avg("tre_ngay"), 4).alias("tre_tb"),
                     F.expr("percentile_approx(tre_ngay, 0.5)").alias("tre_trung_vi"),
                     F.expr("percentile_approx(tre_ngay, 0.9)").alias("tre_p90"),
                     F.round(F.avg((F.col("tre_ngay") > 0).cast("double")), 4).alias("ty_le_tre_tren_0")))
    ghi_csv_nho(tong_hop.orderBy("thang", "kenh", "nhom_sp"), os.path.join(a.ra, "thang_kenh_sanpham_csv"))
    n_tong_hop = spark.read.option("header", True).csv(os.path.join(a.ra, "thang_kenh_sanpham_csv")).count()

    chuoi_ngay = (sach_all.groupBy("ngay_nhan")
                  .agg(F.count("*").alias("so_kn"), F.round(F.avg("tre_ngay"), 4).alias("tre_tb")))
    ghi_csv_nho(chuoi_ngay.orderBy("ngay_nhan"), os.path.join(a.ra, "chuoi_ngay_csv"))

    chuoi_thang = (sach_all.groupBy("thang")
                   .agg(F.count("*").alias("so_kn"), F.avg("tre_ngay").alias("tre_tb")))
    ghi_csv_nho(chuoi_thang.orderBy("thang"), os.path.join(a.ra, "chuoi_thang_csv"))
    in_dong(f"\n[B4] Tổng hợp ({time.time() - t0:,.1f} s)")
    in_dong(f"     Bảng tháng x kênh x nhóm sản phẩm: {n_tong_hop:,d} dòng")

    theo_kenh = (sach_all.groupBy("kenh").agg(F.count("*").alias("so_kn"),
                                               F.avg("tre_ngay").alias("tre_tb"))
                 .orderBy(F.desc("so_kn")).collect())  # <= 10 dòng
    in_dong("     Độ trễ bình quân theo kênh (toàn bộ):")
    for r in theo_kenh:
        in_dong(f"       {r['kenh']:<14s} {r['so_kn']:>12,d} khiếu nại | {r['tre_tb']:8.3f} ngày")

    theo_nhom = (sach_all.groupBy("nhom_sp").agg(F.count("*").alias("so_kn"),
                                                  F.avg("tre_ngay").alias("tre_tb"))
                 .orderBy(F.desc("so_kn")).collect())  # <= 15 dòng
    in_dong("     Độ trễ bình quân theo nhóm sản phẩm (toàn bộ):")
    for r in theo_nhom:
        in_dong(f"       {r['nhom_sp']:<26s} {r['so_kn']:>12,d} khiếu nại | {r['tre_tb']:8.3f} ngày")

    r_thang = chuoi_thang.stat.corr("so_kn", "tre_tb")
    r_ngay = chuoi_ngay.stat.corr("so_kn", "tre_tb")
    n_thang = chuoi_thang.count()
    in_dong(f"     Tương quan số khiếu nại và độ trễ bình quân: theo tháng r = {r_thang:+.3f} "
            f"({n_thang} tháng) | theo ngày r = {r_ngay:+.3f}")
    # Tương quan trong từng kênh: tách hiệu ứng thành phần kênh khỏi hiệu ứng tải
    in_dong("     Tương quan theo tháng trong từng kênh:")
    thang_kenh = (sach_all.groupBy("kenh", "thang")
                  .agg(F.count("*").alias("so_kn"), F.avg("tre_ngay").alias("tre_tb")))
    for r in (thang_kenh.groupBy("kenh")
              .agg(F.corr("so_kn", "tre_tb").alias("r"), F.count("*").alias("so_thang"))
              .orderBy("kenh").collect()):
        r_txt = f"{r['r']:+.3f}" if r["r"] is not None else "  n/a"
        in_dong(f"       {r['kenh']:<14s} r = {r_txt} ({r['so_thang']} tháng)")

    if not a.giu_vung_tam:
        import shutil
        shutil.rmtree(vung_tam, ignore_errors=True)
        in_dong(f"\nĐã xóa vùng tạm {vung_tam}")

    in_dong("=" * 78)
    in_dong(f"HOÀN TẤT | Tổng thời gian chạy: {time.time() - t_bat_dau:,.1f} s "
            f"({(time.time() - t_bat_dau) / 60:,.1f} phút)")
    in_dong("=" * 78)
    spark.stop()


if __name__ == "__main__":
    main()

