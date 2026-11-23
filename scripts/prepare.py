import csv
import os

os.makedirs("data/logs", exist_ok=True)
input_file = "data/2019-Oct.csv"

# Đặt None để chạy toàn bộ file (~2.5-3 GB sau khi lọc), hoặc đặt số dòng (vd: 5_000_000) nếu muốn file ~650 MB (> 500 MB chuẩn đề bài)
max_valid_rows = None  

log_part = 1
log_lines = 0
valid_count = 0
log_f = None
log_writer = None

with open(input_file, "r", encoding="utf-8") as f_in, \
     open("data/orders.csv", "w", newline="", encoding="utf-8") as f_ord:

    reader = csv.reader(f_in)
    header = next(reader)  # ['event_time', 'event_type', 'product_id', 'category_id', 'category_code', 'brand', 'price', 'user_id', 'user_session']
    num_cols = len(header)

    ord_writer = csv.writer(f_ord)
    ord_writer.writerow(header)

    for row in reader:
        # Bỏ qua dòng nếu thiếu cột hoặc có bất kỳ trường nào rỗng
        if len(row) != num_cols or any(not cell or not cell.strip() for cell in row):
            continue

        # Chia luồng 1: Đơn hàng (purchase) -> PostgreSQL
        if row[1] == "purchase":
            ord_writer.writerow(row)
        # Chia luồng 2: Hành vi khác (view, cart...) -> File .log cho NiFi (mỗi file 1 triệu dòng)
        else:
            if log_lines % 1_000_000 == 0:
                if log_f:
                    log_f.close()
                log_f = open(f"data/logs/clickstream_{log_part}.log", "w", newline="", encoding="utf-8")
                log_writer = csv.writer(log_f)
                log_part += 1
            log_writer.writerow(row)
            log_lines += 1

        valid_count += 1
        if max_valid_rows and valid_count >= max_valid_rows:
            break

if log_f:
    log_f.close()

print(f"Hoàn tất! Tổng số dòng sạch giữ lại: {valid_count:,}")