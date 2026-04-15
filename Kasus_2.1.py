import threading
import time
from queue import Queue

# -------- SHARED DATA --------
data_queue = Queue()

# -------- THREAD 1 : READER - Membaca isi file --------
def reader_thread(filename: str):
  """
  Membaca isi file baris per baris, lalu memasukkan setiap baris ke dalam queue.
  Queue ini akan dibaca oleh display_thread.
  """

  print(f"[Reader] Mulai membaca file: {filename}")

  try:
    with open(filename, "r", encoding="utf-8") as f:
      lines = f.readlines()

    # Kirim metada: jumlah baris total
    data_queue.put(("START", len(lines)))

    # Kirim setiap baris satu per satu
    for line in lines:
      data_queue.put(("LINE", line.rstrip("\n")))
      time.sleep(0.01)
    
    # Tandai selesai
    data_queue.put(("END", None))
    print(f"[Reader] Selesai - {len(lines)} baris dibaca.")

  except FileNotFoundError:
    data_queue.put(("ERROR", f"File '{filename}', tidak ditemukan."))
    data_queue.put(("END", None))
    print(f"[READER] ERROR: File tidak ditemukan.")


# -------- THREAD 2 : DISPLAY - Menampilkan data ke layar --------
def display_thread():
  """
  Mengambil data dari queue secara bergantian dengan reader_thread.
  Menampilkan setiap baris ke layar dengan format bernomor.
  """
  print("[Display] Menunggu data dari Reader...")

  total_lines = 0 
  while True:
    msg_type, payload = data_queue.get()

    if msg_type == "START":
      print(f"\n{'-' * 5}")
      print(f" MEMULAI TAMPILKAN {payload} BARIS DATA")
      print(f"{'-' * 5}\n")

    elif msg_type == "LINE":
      total_lines += 1
      print(f"[{total_lines:04d}] {payload}")
      time.sleep(0.005)

    elif msg_type in ("END", "ERROR"):
      if msg_type == "ERROR":
        print(f"[Display] GAGAL: {payload}")
      print(f"\n{'-' * 5}")
      print(f" SELESAI - {total_lines} baris ditampilkan.")
      print(f"{'-' * 5}\n")
      break

    # Tandai item sudah selesai diproses
    data_queue.task_done()

# -------- HELPER - Membuat sample file --------
def create_sample_file(filename: str):
  """ 
  Membuat file CSV contoh berisi nama Mahasiswa.
  Agar program bisa dijalankan tanpa peluang error karena file tidak ditemukan.
  """
  sample_data = (
    "Nama,Mata Kuliah,Nilai\n"
    "Andi,Sister,85\n"
    "Budi,Sister,90\n"
    "Citra,Sister,78\n"
    "Dewi,Sister,92\n"
    "Eko,Sister,88\n"
    "Fajar,Sister,81\n"
    "Gita,Sister,95\n"
    "Hana,Sister,76\n"
    "Ika,Sister,89\n"
    "Joko,Sister,84\n"
    "Kiki,Sister,91\n"
    "Lina,Sister,87\n"
    "Mira,Sister,79\n"
    "Nino,Sister,93\n"
    "Oka,Sister,86\n"
    "Putri,Sister,97\n"
    "Qori,Sister,82\n"
    "Rani,Sister,88\n"
    "Sinta,Sister,94\n"
    "Tono,Sister,80\n"
  )
  with open(filename, "w", encoding="utf-8") as f:
    f.write(sample_data)
  print(f"[Setup] File '{filename}' dibuat (20 baris data).")

# -------- MAIN --------
def main():
  filename = "sample_data.txt"

  # Buat sample file jika belum ada
  create_sample_file(filename)

  print("\n" + "-" * 5)
  print(" PROGRAM MULTITHREADING - 2 THREAD")
  print(" Thread 1: Reader (baca file)")
  print(" Thread 2: Display (tampilkan ke layar)")
  print("-" * 5 + "\n")

  t_reader = threading.Thread(target = reader_thread, args = (filename,))
  t_display = threading.Thread(target = display_thread)

  t_reader.start()
  t_display.start()

  t_reader.join()
  t_display.join()

  print("Semua thread telah selesai dieksekusi.")

if __name__ == "__main__":
  main()