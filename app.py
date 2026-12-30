from flask import Flask, render_template, request, redirect, url_for, session, flash
import sqlite3
from functools import wraps
from threading import Lock
from datetime import datetime
import time
import threading
import uuid
import os

app = Flask(__name__)
app.secret_key = "change-this-secret-key"
DB = "students.db"

# Experiment 8: Access Matrix Model
# Rows = roles (subjects); columns = operations on student records (objects).
ACCESS_MATRIX = {
    "admin":   {"view": True, "add": True, "update": True, "delete": True},
    "staff":   {"view": True, "add": False, "update": True, "delete": False},
    "student": {"view": True, "add": False, "update": False, "delete": False},
}

# Experiment 12: Two-Phase Locking (2PL) + Experiment: Hierarchical Deadlock Detection
# Student and department resources are locked by the real CRUD operations below.
record_locks = {}
record_locks_guard = threading.RLock()
lock_owners = {}          # resource -> transaction id
transaction_waits = {}    # transaction id -> set(transaction ids)
transaction_info = {}     # transaction id -> printable information

# Demo setting: keep the first lock briefly so concurrent requests are visible.
DEMO_LOCK_SECONDS = 2

# Experiment: Load Balancing. These are logical application service nodes sharing
# the same SQLite database; requests are genuinely dispatched through this selector.
LOAD_BALANCING_MODE = os.getenv("CAMPUSFLOW_LOAD_BALANCING_MODE", "dynamic").lower()  # static or dynamic
SERVICE_NODES = ("Campus-Node-A", "Campus-Node-B", "Campus-Node-C")
node_active = {name: 0 for name in SERVICE_NODES}
node_requests = {name: 0 for name in SERVICE_NODES}
node_guard = threading.RLock()
round_robin_index = 0


def log(message):
    now = datetime.now().strftime("%H:%M:%S")
    print(f"[{now}] {message}", flush=True)


def dispatch_database_request(operation, callback):
    """Run an actual database operation through the configured load balancer."""
    global round_robin_index
    with node_guard:
        if LOAD_BALANCING_MODE == "static":
            node = SERVICE_NODES[round_robin_index % len(SERVICE_NODES)]
            round_robin_index += 1
            method = "ROUND-ROBIN"
        else:
            node = min(SERVICE_NODES, key=lambda n: (node_active[n], node_requests[n]))
            method = "LEAST-LOADED"
        node_active[node] += 1
        node_requests[node] += 1
        log(f"[LOAD BALANCER/{method}] {operation} -> {node} | active={node_active[node]}")
    try:
        return callback()
    finally:
        with node_guard:
            node_active[node] -= 1
            log(f"[LOAD BALANCER] {node} completed {operation} | active={node_active[node]} | total={node_requests[node]}")


def get_record_lock(resource):
    with record_locks_guard:
        if resource not in record_locks:
            record_locks[resource] = threading.Lock()
        return record_locks[resource]


def _find_cycle_from(start):
    """Campus coordinator: detect a cycle in the combined wait-for graph."""
    path = []
    visiting = set()
    visited = set()

    def visit(node):
        if node in visiting:
            return path[path.index(node):] + [node]
        if node in visited:
            return None
        visiting.add(node)
        path.append(node)
        for nxt in transaction_waits.get(node, set()):
            cycle = visit(nxt)
            if cycle:
                return cycle
        path.pop()
        visiting.remove(node)
        visited.add(node)
        return None

    return visit(start)


def _hierarchical_deadlock_check(txid, resource):
    """Department coordinator reports local waits; campus coordinator checks globally."""
    info = transaction_info.get(txid, {})
    department = info.get("department", "Unknown")
    # Department coordinator: inspect wait edges involving this department's transactions.
    local_transactions = {
        tid for tid, details in transaction_info.items()
        if details.get("department") == department
    }
    local_edges = sum(
        1 for tid in local_transactions
        for owner in transaction_waits.get(tid, set())
        if owner in local_transactions
    )
    log(f"[DEPARTMENT COORDINATOR:{department}] reports {local_edges} local wait edge(s) for {resource}")
    # Campus coordinator: combine reports and check the complete wait-for graph.
    cycle = _find_cycle_from(txid)
    log("[CAMPUS COORDINATOR] combined department reports; checking global wait-for graph")
    if cycle:
        labels = [transaction_info.get(t, {}).get("label", t[:6]) for t in cycle]
        log("[HIERARCHICAL DEADLOCK DETECTED] " + " -> ".join(labels))
        # Deterministic victim selection prevents both competing requests from aborting.
        victim = max(set(cycle[:-1]))
        victim_label = transaction_info.get(victim, {}).get("label", victim[:6])
        if txid == victim:
            log(f"[CAMPUS COORDINATOR] selected {victim_label} as the single deadlock victim")
            return cycle
        log(f"[CAMPUS COORDINATOR] {victim_label} is the selected victim; {info.get('label', txid[:6])} keeps waiting")
    return None


def acquire_transaction_resources(resources, username, department, label, timeout=12):
    """Acquire multiple real resources using 2PL; detect and abort a deadlock victim."""
    txid = uuid.uuid4().hex
    acquired = []
    transaction_info[txid] = {"username": username, "department": department, "label": label}
    deadline = time.monotonic() + timeout
    try:
        for resource in resources:
            lock = get_record_lock(resource)
            log(f"[2PL] {label} requests {resource}")
            while True:
                got = lock.acquire(blocking=False)
                if got:
                    with record_locks_guard:
                        lock_owners[resource] = txid
                        transaction_waits.pop(txid, None)
                    acquired.append((resource, lock))
                    log(f"[2PL] {label} acquired {resource} (growing phase)")
                    # Small demo gap makes real competing multi-resource transactions observable.
                    if len(resources) > 1 and resource != resources[-1]:
                        time.sleep(0.15)
                    break

                with record_locks_guard:
                    owner = lock_owners.get(resource)
                    if owner and owner != txid:
                        transaction_waits.setdefault(txid, set()).add(owner)
                cycle = _hierarchical_deadlock_check(txid, resource)
                if cycle:
                    log(f"[HIERARCHICAL DEADLOCK] aborting victim {label}; releasing its acquired locks")
                    _abort_transaction(txid, acquired)
                    return None, []
                if time.monotonic() >= deadline:
                    log(f"[2PL] {label} timed out waiting for {resource}")
                    _abort_transaction(txid, acquired)
                    return None, []
                time.sleep(0.08)
        transaction_waits.pop(txid, None)
        return txid, acquired
    except Exception:
        for resource, lock in reversed(acquired):
            with record_locks_guard:
                lock_owners.pop(resource, None)
            lock.release()
        raise
    finally:
        # Waiting edges are removed when the transaction has acquired all resources or exits.
        if txid not in transaction_waits:
            pass


def _abort_transaction(txid, acquired):
    """Release every lock held by an aborted transaction and clear graph edges."""
    for resource, held_lock in reversed(acquired):
        with record_locks_guard:
            if lock_owners.get(resource) == txid:
                lock_owners.pop(resource, None)
        held_lock.release()
        log(f"[DEADLOCK RECOVERY] released {resource} from aborted transaction")
    with record_locks_guard:
        transaction_waits.pop(txid, None)
        for waiting_tx in list(transaction_waits):
            transaction_waits[waiting_tx].discard(txid)
            if not transaction_waits[waiting_tx]:
                transaction_waits.pop(waiting_tx, None)
        transaction_info.pop(txid, None)


def release_transaction_resources(txid, acquired, label):
    for resource, lock in reversed(acquired):
        with record_locks_guard:
            if lock_owners.get(resource) == txid:
                lock_owners.pop(resource, None)
            transaction_waits.pop(txid, None)
        lock.release()
        log(f"[2PL] {label} released {resource} (shrinking phase)")
    transaction_info.pop(txid, None)


def get_db():
    conn = sqlite3.connect(DB, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            role TEXT NOT NULL,
            student_id INTEGER
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS students (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            roll_no TEXT UNIQUE NOT NULL,
            name TEXT NOT NULL,
            department TEXT NOT NULL,
            year TEXT NOT NULL,
            email TEXT NOT NULL,
            marks INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT
        )""")
        count = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        if count == 0:
            db.executemany(
                "INSERT INTO users(username,password,role,student_id) VALUES(?,?,?,?)",
                [
                    ("admin", "admin123", "admin", None),
                    ("staff", "staff123", "staff", None),
                    ("student", "student123", "student", 1),
                ],
            )
        count = db.execute("SELECT COUNT(*) FROM students").fetchone()[0]
        if count == 0:
            db.executemany(
                """INSERT INTO students(roll_no,name,department,year,email,marks,updated_at)
                   VALUES(?,?,?,?,?,?,?)""",
                [
                    ("CSE001", "Ananya", "CSE", "M.Tech 1st Year", "ananya@example.com", 85, datetime.now().isoformat(timespec="seconds")),
                    ("CSE002", "Rahul", "CSE", "M.Tech 1st Year", "rahul@example.com", 78, datetime.now().isoformat(timespec="seconds")),
                    ("CSE003", "Sravya", "CSE", "M.Tech 2nd Year", "sravya@example.com", 92, datetime.now().isoformat(timespec="seconds")),
                ],
            )

def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if "user_id" not in session:
            return redirect(url_for("login"))
        return view(*args, **kwargs)
    return wrapped

def has_permission(operation):
    role = session.get("role")
    return ACCESS_MATRIX.get(role, {}).get(operation, False)

def permission_required(operation):
    def decorator(view):
        @wraps(view)
        def wrapped(*args, **kwargs):
            if not has_permission(operation):
                flash("Access denied: your role cannot perform this operation.", "error")
                return redirect(url_for("dashboard"))
            return view(*args, **kwargs)
        return wrapped
    return decorator

@app.route("/", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        def authenticate_user():
            with get_db() as db:
                return db.execute(
                    "SELECT * FROM users WHERE username=? AND password=?",
                    (username, password),
                ).fetchone()
        user = dispatch_database_request("user authentication", authenticate_user)
        if user:
            session.clear()
            session["user_id"] = user["id"]
            session["username"] = user["username"]
            session["role"] = user["role"]
            session["student_id"] = user["student_id"]
            return redirect(url_for("dashboard"))
        flash("Invalid username or password.", "error")
    return render_template("login.html")

@app.route("/dashboard")
@login_required
def dashboard():
    def read_students():
        with get_db() as db:
            if session["role"] == "student":
                return db.execute("SELECT * FROM students WHERE id=?", (session["student_id"],)).fetchall()
            return db.execute("SELECT * FROM students ORDER BY id DESC").fetchall()
    rows = dispatch_database_request("dashboard student-record read", read_students)
    with node_guard:
        balancing_stats = {"mode": LOAD_BALANCING_MODE, "requests": dict(node_requests), "active": dict(node_active)}
    return render_template("dashboard.html", students=rows, permissions=ACCESS_MATRIX[session["role"]], balancing_stats=balancing_stats)

@app.route("/students/add", methods=["GET", "POST"])
@login_required
@permission_required("add")
def add_student():
    if request.method == "POST":
        data = (
            request.form["roll_no"].strip(), request.form["name"].strip(),
            request.form["department"].strip(), request.form["year"].strip(),
            request.form["email"].strip(), int(request.form["marks"]),
            datetime.now().isoformat(timespec="seconds"),
        )
        try:
            def insert_student():
                with get_db() as db:
                    db.execute("""INSERT INTO students
                        (roll_no,name,department,year,email,marks,updated_at)
                        VALUES(?,?,?,?,?,?,?)""", data)
            dispatch_database_request("add student", insert_student)
            flash("Student record added successfully.", "success")
            return redirect(url_for("dashboard"))
        except sqlite3.IntegrityError:
            flash("Roll number already exists.", "error")
    return render_template("student_form.html", student=None, action="Add")

@app.route("/students/<int:student_id>/edit", methods=["GET", "POST"])
@login_required
@permission_required("update")
def edit_student(student_id):
    with get_db() as db:
        student = db.execute("SELECT * FROM students WHERE id=?", (student_id,)).fetchone()
    if not student:
        flash("Student record not found.", "error")
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        username = session.get("username", "unknown")
        department = request.form["department"].strip()
        record_label = student["roll_no"]
        # Update transactions lock the student first, then its department resource.
        resources = [f"student:{student_id}", f"department:{department}"]
        txid, acquired = acquire_transaction_resources(resources, username, department, f"UPDATE-{record_label}")
        if not txid:
            flash("Update cancelled: a deadlock was detected or a required lock timed out. Please retry.", "error")
            return redirect(url_for("dashboard"))
        try:
            if DEMO_LOCK_SECONDS > 0:
                time.sleep(DEMO_LOCK_SECONDS)
            def update_student():
                with get_db() as db:
                    db.execute("""UPDATE students
                        SET name=?, department=?, year=?, email=?, marks=?, updated_at=?
                        WHERE id=?""",
                        (request.form["name"].strip(), department, request.form["year"].strip(),
                         request.form["email"].strip(), int(request.form["marks"]),
                         datetime.now().isoformat(timespec="seconds"), student_id))
            dispatch_database_request(f"update student {record_label}", update_student)
            log(f"[2PL] UPDATE COMMITTED for {record_label}")
            flash("Student record updated successfully. 2PL and hierarchical deadlock monitoring were applied.", "success")
        except Exception as exc:
            log(f"[2PL] UPDATE FAILED for {record_label}: {exc}")
            raise
        finally:
            release_transaction_resources(txid, acquired, f"UPDATE-{record_label}")
        return redirect(url_for("dashboard"))

        try:
            log_lock(f"LOCK ACQUIRED | {role} ({username}) | {record_label} | GROWING PHASE complete")
            if DEMO_LOCK_SECONDS > 0:
                log_lock(f"DEMO HOLD | keeping lock for {DEMO_LOCK_SECONDS} seconds so waiting is visible")
                time.sleep(DEMO_LOCK_SECONDS)

            # Critical section: only the lock owner updates this student record.
            with get_db() as db:
                db.execute("""UPDATE students
                    SET name=?, department=?, year=?, email=?, marks=?, updated_at=?
                    WHERE id=?""",
                    (
                        request.form["name"].strip(),
                        request.form["department"].strip(),
                        request.form["year"].strip(),
                        request.form["email"].strip(),
                        int(request.form["marks"]),
                        datetime.now().isoformat(timespec="seconds"),
                        student_id,
                    ),
                )
            log_lock(f"UPDATE COMMITTED | {role} ({username}) | {record_label}")
            flash("Student record updated using 2PL exclusive locking.", "success")
        except Exception as exc:
            log_lock(f"UPDATE FAILED | {role} ({username}) | {record_label} | {exc}")
            raise
        finally:
            # Shrinking phase: release the lock after the update completes.
            lock.release()
            log_lock(f"LOCK RELEASED | {role} ({username}) | {record_label} | SHRINKING PHASE")

        return redirect(url_for("dashboard"))
    return render_template("student_form.html", student=student, action="Update")

@app.route("/students/<int:student_id>/delete", methods=["POST"])
@login_required
@permission_required("delete")
def delete_student(student_id):
    with get_db() as db:
        student = db.execute("SELECT department, roll_no FROM students WHERE id=?", (student_id,)).fetchone()
    if not student:
        flash("Student record not found.", "error")
        return redirect(url_for("dashboard"))
    # Delete takes department first, then student. Update takes student first,
    # then department; this real CRUD lock-order difference is monitored for cycles.
    username = session.get("username", "unknown")
    department = student["department"]
    label = f"DELETE-{student['roll_no']}"
    txid, acquired = acquire_transaction_resources(
        [f"department:{department}", f"student:{student_id}"], username, department, label)
    if not txid:
        flash("Delete cancelled because the record is involved in a lock conflict/deadlock.", "error")
        return redirect(url_for("dashboard"))
    try:
        def delete_student_record():
            with get_db() as db:
                db.execute("DELETE FROM students WHERE id=?", (student_id,))
        dispatch_database_request(f"delete student {student['roll_no']}", delete_student_record)
        flash("Student record deleted successfully with transaction locking.", "success")
    finally:
        release_transaction_resources(txid, acquired, label)
    return redirect(url_for("dashboard"))

@app.route("/access-matrix")
@login_required
def access_matrix():
    return render_template("access_matrix.html", matrix=ACCESS_MATRIX)

@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))

if __name__ == "__main__":
    init_db()
    app.run(debug=True, threaded=True)
