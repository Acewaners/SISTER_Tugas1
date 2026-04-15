import threading
from queue import Queue
import time

# -------- Shared Struckture --------
job_queue = Queue()
result_queue = Queue()
display_queue = Queue()

NUM_READER_THREADS = 4

# -------- File Split Utility --------
def split_file_chunks(filename, num_chunks):
  """
  Membagi file menjadi N bagian (chunk) berdasarkan jumlah baris.
  Mengembalikan list of (start_line, num_lines, chunk_id).
  """
  with open(filename, "r", encoding = "utf-8") as f:
    lines = f.readlines()

  total_lines = len(lines)
  chunk_size = total_lines // num_chunks
  chunks = []

  for i in range(num_chunks):
    start = i * chunk_size
    if i == num_chunks - 1:
      end = total_lines
    else:
      end = start + chunk_size
    chunks.append((start, end - start, i))

  return chunks
  
# -------- Reader Worker --------
def reader_worker(worker_id, filename):
  """
  Worker thread untuk membaca chunk file dan menghitung jumlah baris.
  """
  while True:
    start_line, num_lines, chunk_id = job_queue.get()

    # Job dengan start_line = -1 adalah sinyal STOP
    if start_line < 0:
      break

    try:
      with open(filename, "r", encoding = "utf-8") as f:
        lines = f.readlines()
      chunk_lines = lines[start_line : start_line + num_lines]

      result_queue.put(("CHUNK_START", chunk_id, worker_id))
      for line in chunk_lines:
        if line.strip():
          result_queue.put(("LINE", chunk_id, line.strip()))

      result_queue.put(("CHUNK_DONE", chunk_id))

    except Exception as e:
      result_queue.put(("ERROR", str(e)))

    job_queue.task_done()

# -------- Coordinator Thread --------
def coordinator_thread(num_chunks_total):
  """
  Mengambil hasil dari result_queue dan mengirim ke display_queue secara berurutan berdasarkan chunk_id.
  """
  job_queue.join()
  result_queue.put(("FINALIZE", None))

# -------- Display Thread --------
def display_thread():
  """
  Menampilkan hasil dari result_queue ke layar dengan format yang rapi.
  """
  chunk_counts= {}
  total_lines = 0
  done_chunks = set()

  while True :
    msg = result_queue.get()
    msg_type = msg [0]

    if msg_type == "CHUNK_START":
      _, chunk_id, worker_id = msg
      cid = int(chunk_id)
      if cid not in chunk_counts:
        chunk_counts[cid] = 0
      print(f"  [Worker-{worker_id}] Memproses chunk-{cid}")

    elif msg_type == "LINE":
      _, chunk_id, line = msg
      total_lines += 1
      chunk_counts[int(chunk_id)] = chunk_counts.get(int(chunk_id), 0) + 1
      print(f"  -> {line}")

    elif msg_type == "CHUNK_DONE":
      _, chunk_id = msg
      done_chunks.add(int(chunk_id))
    
    elif msg_type == "FINALIZE":
      print(f"\n{'-' * 5}")
      print(f"SELESAI - Total {total_lines} baris ditampilkan dari {len(done_chunks)} chunk")
      print(f" Rincian: {dict(sorted(chunk_counts.items()))}" )
      print(f"{'-' * 5}\n")
      break

    try:
      result_queue.task_done()
    except ValueError:
      pass

# --------- MAIN ---------
def main():
  filename = "sample_data_parallel.txt"

  # 0. Buat sample file
  create_sample_file(filename)
  print('-' * 5)
  print("Program Multithreading - N Thread (Chunk Parallel)")
  print(f" Worker threads : {NUM_READER_THREADS}")
  print('-' * 5)
  print()

  # 1. Pecah file menjadi chunk
  chunks = split_file_chunks(filename, NUM_READER_THREADS)

  # Pasan job ke queue
  for chunk in chunks:
    job_queue.put(chunk)
  
  # 2. Buat dan start worker threads
  workers = []
  for i in range(NUM_READER_THREADS):
    t = threading.Thread(
      target=reader_worker,
      args=(i, filename),
      name=f"Worker-{i}")
    t.start()
    workers.append(t)

  # Display Thread
  t_display = threading.Thread(target=display_thread, name="Display")
  t_coordinator = threading.Thread(
    target=coordinator_thread, 
    args = (len(chunks),),
    name="Coordinator")
  t_display.start()
  t_coordinator.start()

  # Stop Signal — kirim N kali (satu untuk tiap worker) sebelum join
  for _ in range(NUM_READER_THREADS):
    job_queue.put((-1, -1, -1))

  # Tunggu semua worker selesai
  for w in workers:
    w.join()

  # FINALIZE dari main
  result_queue.put(("FINALIZE", None))
  t_display.join()

  print("Semua thread telah selesai dieksekusi.")

def create_sample_file(filename):
  lines = [
    f"Nama-{i:02d}, Mata Kuliah-{i%5}, Nilai-{70+i}" for i in range(20)
  ]
  text = "Nama, Mata Kuliah, Nilai\n" + "\n".join(lines) + "\n"
  with open(filename, "w", encoding="utf-8") as f:
    f.write(text)
  print(f"[Setup] Sample file '{filename}' dibuat dengan 20 baris data.")

if __name__ == "__main__":
  main()