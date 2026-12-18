# -*- coding: utf-8 -*-
"""Cắt khiếu nại của MỘT tháng (theo cột Date received) từ complaints.csv, giữ nguyên 15 cột.
Cách dùng: python cat_thang.py du_lieu_goc/complaints.csv 2025-09 du_lieu_goc/thang_2025_09.csv
Đọc bằng module csv nên an toàn với trường có dấu phẩy hoặc xuống dòng trong ngoặc kép."""
import csv
import sys

sys.stdout.reconfigure(encoding="utf-8")  # in tiếng Việt được cả trên console Windows
vao, thang, ra = sys.argv[1], sys.argv[2], sys.argv[3]
doc = ghi = 0
with open(vao, newline="", encoding="utf-8") as f, open(ra, "w", newline="", encoding="utf-8") as g:
    r, w = csv.reader(f), csv.writer(g, lineterminator="\n")
    w.writerow(next(r))
    for dong in r:
        doc += 1
        if dong[0][:7] == thang:
            w.writerow(dong); ghi += 1
print(f"Đã đọc {doc:,d} dòng dữ liệu, ghi {ghi:,d} dòng của tháng {thang} vào {ra}")
