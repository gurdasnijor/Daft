import threading, time
running = {"now": 0, "peak": 0}
lock = threading.Lock()

def work(prefix, id):
    with lock:
        running["now"] += 1
        running["peak"] = max(running["peak"], running["now"])
    time.sleep(1.0)
    with lock:
        running["now"] -= 1
    return prefix + id
