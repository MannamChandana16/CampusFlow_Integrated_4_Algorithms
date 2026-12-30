# CampusFlow – Student Information System

CampusFlow is a Flask + SQLite student information system. The four algorithms are integrated into the application's real login, dashboard, and student-record operations; the last two are not separate demonstration pages.

## Run (Windows)
1. Extract the ZIP file.
2. Open PowerShell in the `Student_Information_System` folder.
3. Run `pip install -r requirements.txt`.
4. Run `python app.py`.
5. Open `http://127.0.0.1:5000`.

## Demo accounts
- Admin: `admin` / `admin123`
- Staff: `staff` / `staff123`
- Student: `student` / `student123`

## Where each algorithm is implemented

1. **Access Matrix Model** – the login role is checked by `permission_required()` before add, update, and delete routes are allowed. The dashboard also uses the matrix to show only permitted actions.
2. **Two-Phase Locking (2PL)** – actual student update and delete operations acquire exclusive resource locks before writing to SQLite and release them after the transaction.
3. **Hierarchical Deadlock Detection** – actual update and delete transactions acquire two resources in different orders: update takes the student resource then department resource; delete takes department then student. The department coordinator reports local wait edges and the campus coordinator checks the combined wait-for graph. If a cycle is found, the requesting transaction is aborted and its acquired locks are released.
4. **Load Balancing** – actual login, dashboard reads, and student add/update/delete database operations pass through `dispatch_database_request()`. Dynamic mode selects the logical node with the least active work; static mode uses Round Robin.

## Demonstrating load balancing

Dynamic mode is enabled by default. Perform login and student-record operations, then look at the dashboard's **Load balancing is active** panel and the terminal. The terminal identifies which logical node handled each real database request.

To use Static Round Robin instead, open PowerShell in the project folder and run:
```powershell
$env:CAMPUSFLOW_LOAD_BALANCING_MODE="static"
python app.py
```

To return to Dynamic Least-Loaded mode:
```powershell
$env:CAMPUSFLOW_LOAD_BALANCING_MODE="dynamic"
python app.py
```

## Demonstrating hierarchical deadlock detection

The detector is part of the real update/delete transaction lock manager. For a controlled concurrency test:
1. Start the Flask server once and keep the terminal visible.
2. Open two separate browser sessions (normal and Incognito/InPrivate) and sign in as Admin in both.
3. Open the same student's Edit form in one session. In the other session, use Delete for that same student.
4. Submit the two operations almost simultaneously. Update and delete request the student and department resources in opposite orders. When their lock requests overlap, the department coordinator reports local waits and the campus coordinator checks for a cycle. One transaction is aborted as the deadlock victim; the other can finish.

A deadlock requires overlapping requests, so it may take more than one attempt to reproduce. The lock manager also detects waits and applies a timeout if no cycle forms.

## Technical scope

The three load-balancer nodes are logical application workers inside one Flask process and share the same SQLite database. They are not separate physical machines or independently hosted servers. The hierarchical lock manager also runs in that Flask process. This is an integrated lab implementation, not a production distributed cluster. `DEMO_LOCK_SECONDS` and the short resource-acquisition gap make concurrent behavior easier to observe; set `DEMO_LOCK_SECONDS = 0` for faster normal operation.
