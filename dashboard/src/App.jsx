
import { useEffect, useState } from "react";

const API = "https://queueforge-distributed-platform-v2.onrender.com";

async function readApiResponse(response, fallbackMessage) {
  let data;

  try {
    data = await response.json();
  } catch {
    data = {
      detail: `Server returned an invalid response (HTTP ${response.status}).`
    };
  }

  if (!response.ok) {
    throw new Error(
      data.detail ||
      data.message ||
      `${fallbackMessage} (HTTP ${response.status})`
    );
  }

  return data;
}

function formatValue(value) {
  if (value === undefined || value === null) {
    return "Not available";
  }

  if (typeof value === "object") {
    return JSON.stringify(value, null, 2);
  }

  return String(value);
}

export default function App() {
  const [health, setHealth] = useState("Checking...");

  const [stats, setStats] = useState({
    total: 0,
    queued: 0,
    scheduled: 0,
    processing: 0,
    completed: 0,
    failed: 0
  });

  const [recentJobs, setRecentJobs] = useState([]);
  const [filename, setFilename] = useState("");
  const [jobId, setJobId] = useState("");
  const [job, setJob] = useState(null);

  const [loading, setLoading] = useState(false);
  const [checking, setChecking] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [message, setMessage] = useState("");

  const [searchTerm, setSearchTerm] = useState("");
  const [statusFilter, setStatusFilter] = useState("all");

  async function refreshDashboard() {
    try {
      const [healthResponse, statsResponse, jobsResponse] =
        await Promise.all([
          fetch(`${API}/health`),
          fetch(`${API}/stats`),
          fetch(`${API}/jobs`)
        ]);

      const [healthData, statsData, jobsData] = await Promise.all([
        readApiResponse(healthResponse, "Health check failed"),
        readApiResponse(statsResponse, "Statistics unavailable"),
        readApiResponse(jobsResponse, "Job list unavailable")
      ]);

      setHealth(healthData.status || "Unknown");
      setStats(statsData);
      setRecentJobs(Array.isArray(jobsData.jobs) ? jobsData.jobs : []);

    } catch (error) {
      setHealth("Disconnected");
      console.error("Dashboard refresh failed:", error);
    }
  }

  async function handleManualRefresh() {
    setRefreshing(true);
    await refreshDashboard();
    setRefreshing(false);
  }

  useEffect(() => {
    const initial = setTimeout(() => {
      refreshDashboard();
    }, 0);

    const timer = setInterval(refreshDashboard, 5000);

    return () => {
      clearTimeout(initial);
      clearInterval(timer);
    };
  }, []);

  async function createJob(e) {
    e.preventDefault();

    if (!filename.trim()) {
      setMessage("Please enter a file name.");
      return;
    }

    setLoading(true);
    setMessage("");
    setJob(null);

    try {
      const response = await fetch(`${API}/jobs`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          task_name: "process_file",
          payload: {
            filename: filename.trim()
          }
        })
      });

      const data = await readApiResponse(
        response,
        "Could not create job"
      );

      setJobId(data.job_id);
      setJob(data);
      setMessage("Job submitted successfully!");
      setFilename("");

      await refreshDashboard();

    } catch (error) {
      setMessage(error.message);
    } finally {
      setLoading(false);
    }
  }

  async function loadJob(id) {
    if (!id.trim()) {
      setMessage("Please enter a job ID.");
      return;
    }

    setChecking(true);
    setMessage("");

    try {
      const response = await fetch(
        `${API}/jobs/${encodeURIComponent(id.trim())}`
      );

      const data = await readApiResponse(
        response,
        "Could not retrieve job"
      );

      setJob(data);
      setJobId(data.job_id || id);
      setMessage("Job details refreshed successfully.");

    } catch (error) {
      setMessage(error.message);
    } finally {
      setChecking(false);
    }
  }

  async function checkJob() {
    await loadJob(jobId);
  }

  async function selectJob(item) {
    setJob(item);
    setJobId(item.job_id);
    setMessage("Loading latest job details...");

    await loadJob(item.job_id);
  }

  const cards = [
    ["Total Jobs", stats.total],
    ["Queued", stats.queued],
    ["Processing", stats.processing],
    ["Completed", stats.completed],
    ["Failed", stats.failed],
    ["Scheduled", stats.scheduled]
  ];

  const statusColor = {
    completed: "#36d399",
    failed: "#ff7070",
    queued: "#f5c76b",
    processing: "#80a5ff",
    scheduled: "#c49bff"
  };

  const filteredJobs = recentJobs.filter((item) => {
    const search = searchTerm.toLowerCase();

    const matchesSearch = [
      item.job_id,
      item.task_name,
      item.payload?.filename,
      item.status
    ].some((value) =>
      String(value || "").toLowerCase().includes(search)
    );

    const matchesStatus =
      statusFilter === "all" || item.status === statusFilter;

    return matchesSearch && matchesStatus;
  });

  const detailFields = [
    ["Job ID", job?.job_id],
    ["Task", job?.task_name],
    ["Status", job?.status],
    ["Attempts", job?.attempts],
    ["Created At", job?.created_at],
    ["Updated At", job?.updated_at],
    ["Started At", job?.started_at],
    ["Completed At", job?.completed_at],
    ["Scheduled At", job?.scheduled_at],
    ["Next Retry At", job?.next_retry_at],
    ["Failed At", job?.failed_at],
    ["Dead Letter", job?.dead_letter === undefined
      ? "Not available"
      : job.dead_letter ? "Yes" : "No"]
  ];

  return (
    <div className="app">
      <style>{`
        * {
          box-sizing: border-box;
        }

        body {
          margin: 0;
          background: #0b1020;
          color: #edf2ff;
          font-family: Arial, sans-serif;
        }

        .app {
          min-height: 100vh;
        }

        .sidebar {
          width: 230px;
          background: #10182b;
          border-right: 1px solid #26334d;
          padding: 30px 20px;
          position: fixed;
          top: 0;
          bottom: 0;
        }

        .logo {
          font-size: 23px;
          font-weight: 800;
          color: #7c9cff;
          margin-bottom: 48px;
        }

        .nav {
          padding: 13px;
          border-radius: 9px;
          background: #202e4c;
          color: white;
          font-size: 14px;
        }

        .main {
          margin-left: 230px;
          padding: 42px;
          max-width: 1500px;
        }

        .top {
          display: flex;
          justify-content: space-between;
          align-items: center;
          gap: 15px;
          flex-wrap: wrap;
        }

        h1 {
          margin: 0 0 9px;
          font-size: 30px;
        }

        .muted {
          color: #93a3bf;
          font-size: 14px;
        }

        .status {
          border: 1px solid #34415c;
          border-radius: 30px;
          padding: 10px 15px;
          font-size: 13px;
        }

        .cards {
          display: grid;
          grid-template-columns: repeat(3, 1fr);
          gap: 18px;
          margin: 35px 0;
        }

        .card {
          background: #141f35;
          border: 1px solid #263550;
          border-radius: 14px;
          padding: 22px;
        }

        .card h3 {
          color: #9eacc5;
          font-size: 13px;
          font-weight: 500;
          margin: 0 0 16px;
        }

        .value {
          font-size: 27px;
          font-weight: 700;
        }

        .section {
          margin-top: 25px;
        }

        .section h2 {
          font-size: 19px;
          margin-bottom: 17px;
        }

        input,
        select {
          width: 100%;
          background: #0d1629;
          border: 1px solid #354461;
          color: white;
          border-radius: 8px;
          padding: 14px;
          outline: none;
          margin: 10px 0 14px;
        }

        input:focus,
        select:focus {
          border-color: #7895ff;
        }

        button {
          background: #5579f7;
          color: white;
          border: 0;
          padding: 13px 19px;
          border-radius: 8px;
          cursor: pointer;
          font-weight: 600;
        }

        button:hover {
          background: #4266df;
        }

        button:disabled {
          opacity: .6;
          cursor: wait;
        }

        .secondary-button {
          background: #263550;
        }

        .secondary-button:hover {
          background: #354665;
        }

        .result {
          margin-top: 17px;
          padding: 18px;
          background: #0d1629;
          border-radius: 9px;
          overflow-wrap: anywhere;
        }

        .message {
          color: #9eb7ff;
          margin-top: 15px;
          font-size: 14px;
        }

        .jobrow,
        .toolbar {
          display: flex;
          gap: 12px;
          flex-wrap: wrap;
          align-items: center;
        }

        .jobrow input {
          flex: 1;
          min-width: 200px;
        }

        .toolbar {
          margin: 20px 0;
        }

        .toolbar input {
          flex: 2;
          min-width: 200px;
          margin: 0;
        }

        .toolbar select {
          flex: 1;
          min-width: 150px;
          margin: 0;
        }

        .table-wrap {
          overflow-x: auto;
        }

        table {
          width: 100%;
          border-collapse: collapse;
          min-width: 650px;
          text-align: left;
        }

        th,
        td {
          padding: 14px 12px;
          border-bottom: 1px solid #293750;
          font-size: 13px;
        }

        th {
          color: #93a3bf;
          font-weight: 500;
        }

        td {
          color: #e1e9fa;
        }

        tbody tr {
          transition: background .15s ease;
        }

        tbody tr:hover {
          background: #202e4c;
        }

        .clickable-row {
          cursor: pointer;
        }

        .selected-row {
          background: #202e4c;
          outline: 1px solid #5579f7;
        }

        .job-id {
          max-width: 190px;
          overflow-wrap: anywhere;
          color: #9eb7ff;
        }

        .job-status {
          font-weight: 700;
          text-transform: capitalize;
        }

        .empty {
          color: #93a3bf;
          padding: 20px 0;
          font-size: 14px;
        }

        .detail-grid {
          display: grid;
          grid-template-columns: repeat(2, minmax(0, 1fr));
          gap: 12px;
          margin-top: 15px;
        }

        .detail-item {
          background: #141f35;
          border: 1px solid #293750;
          border-radius: 8px;
          padding: 13px;
          min-width: 0;
        }

        .detail-label {
          color: #93a3bf;
          font-size: 12px;
          margin-bottom: 8px;
        }

        .detail-value {
          font-size: 13px;
          overflow-wrap: anywhere;
        }

        .data-block {
          background: #0b1020;
          padding: 14px;
          border-radius: 8px;
          overflow-x: auto;
          white-space: pre-wrap;
          overflow-wrap: anywhere;
          color: #b8ccff;
          font-size: 12px;
          line-height: 1.6;
          max-height: 350px;
          overflow-y: auto;
        }

        .danger-text {
          color: #ff8585;
        }

        .success-text {
          color: #36d399;
        }

        @media(max-width: 750px) {
          .sidebar {
            position: static;
            width: 100%;
            padding: 18px;
          }

          .logo {
            margin-bottom: 15px;
          }

          .main {
            margin: 0;
            padding: 22px;
          }

          .cards {
            grid-template-columns: repeat(2, 1fr);
          }

          .detail-grid {
            grid-template-columns: 1fr;
          }
        }

        @media(max-width: 420px) {
          .cards {
            grid-template-columns: 1fr;
          }

          .main {
            padding: 14px;
          }
        }
      `}</style>

      <aside className="sidebar">
        <div className="logo">◈ QueueForge</div>

        <div className="nav">
          ▦ &nbsp; Dashboard
        </div>

        <p className="muted" style={{ marginTop: 25 }}>
          JOB MANAGEMENT
        </p>

        <p className="muted">
          Create, search and monitor jobs
        </p>
      </aside>

      <main className="main">
        <div className="top">
          <div>
            <h1>QueueForge Dashboard</h1>
            <div className="muted">
              Distributed background job monitoring and management.
            </div>
          </div>

          <div className="jobrow">
            <div className="status">
              API: <strong>{health}</strong>
            </div>

            <button
              className="secondary-button"
              onClick={handleManualRefresh}
              disabled={refreshing}
            >
              {refreshing ? "Refreshing..." : "↻ Refresh"}
            </button>
          </div>
        </div>

        <div className="cards">
          {cards.map(([label, value]) => (
            <div className="card" key={label}>
              <h3>{label.toUpperCase()}</h3>
              <div className="value">{value}</div>
            </div>
          ))}
        </div>

        <p className="muted">
          Dashboard statistics and recent jobs refresh automatically
          every 5 seconds.
        </p>

        <section className="section card">
          <h2>Create a new job</h2>

          <p className="muted">
            Submit a file-processing task to the QueueForge worker.
          </p>

          <form onSubmit={createJob}>
            <label>File name</label>

            <input
              value={filename}
              onChange={(e) => setFilename(e.target.value)}
              placeholder="example.pdf"
            />

            <button type="submit" disabled={loading}>
              {loading ? "Submitting..." : "＋ Submit Job"}
            </button>
          </form>
        </section>

        <section className="section card">
          <h2>Check job status</h2>

          <p className="muted">
            Enter a job ID or select a job from the recent jobs table.
          </p>

          <div className="jobrow">
            <input
              value={jobId}
              onChange={(e) => setJobId(e.target.value)}
              placeholder="Paste job ID here"
            />

            <button
              onClick={checkJob}
              disabled={checking}
            >
              {checking ? "Checking..." : "Check Status"}
            </button>
          </div>

          {message && (
            <div className="message">
              {message}
            </div>
          )}

          {job && (
            <div className="result">
              <h3>Job Details</h3>

              <div className="detail-grid">
                {detailFields.map(([label, value]) => (
                  <div className="detail-item" key={label}>
                    <div className="detail-label">
                      {label}
                    </div>

                    <div className="detail-value">
                      {formatValue(value)}
                    </div>
                  </div>
                ))}
              </div>

              <h3 style={{ marginTop: 24 }}>
                Payload
              </h3>

              <pre className="data-block">
                {formatValue(job.payload)}
              </pre>

              {job.result !== undefined && job.result !== null && (
                <>
                  <h3 className="success-text">
                    Execution Result
                  </h3>

                  <pre className="data-block">
                    {formatValue(job.result)}
                  </pre>
                </>
              )}

              {job.error && (
                <>
                  <h3 className="danger-text">
                    Failure Reason
                  </h3>

                  <pre className="data-block">
                    {formatValue(job.error)}
                  </pre>
                </>
              )}

              {job.attempt_history && (
                <>
                  <h3 style={{ marginTop: 24 }}>
                    Attempt History
                  </h3>

                  <pre className="data-block">
                    {formatValue(job.attempt_history)}
                  </pre>
                </>
              )}
            </div>
          )}
        </section>

        <section className="section card">
          <h2>Recent Jobs</h2>

          <p className="muted">
            Latest jobs submitted to QueueForge.
            Select any row to inspect its details.
          </p>

          <div className="toolbar">
            <input
              value={searchTerm}
              onChange={(e) => setSearchTerm(e.target.value)}
              placeholder="Search filename, task or job ID..."
            />

            <select
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
            >
              <option value="all">All statuses</option>
              <option value="queued">Queued</option>
              <option value="scheduled">Scheduled</option>
              <option value="processing">Processing</option>
              <option value="completed">Completed</option>
              <option value="failed">Failed</option>
            </select>
          </div>

          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>FILE NAME</th>
                  <th>TASK</th>
                  <th>STATUS</th>
                  <th>ATTEMPTS</th>
                  <th>JOB ID</th>
                </tr>
              </thead>

              <tbody>
                {filteredJobs.map((item) => (
                  <tr
                    key={item.job_id}
                    className={`clickable-row ${
                      job?.job_id === item.job_id
                        ? "selected-row"
                        : ""
                    }`}
                    onClick={() => selectJob(item)}
                  >
                    <td>
                      {item.payload?.filename || "—"}
                    </td>

                    <td>
                      {item.task_name || "—"}
                    </td>

                    <td>
                      <span
                        className="job-status"
                        style={{
                          color:
                            statusColor[item.status] || "#edf2ff"
                        }}
                      >
                        {item.status || "Unknown"}
                      </span>
                    </td>

                    <td>
                      {item.attempts ?? "—"}
                    </td>

                    <td className="job-id">
                      {item.job_id}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>

            {filteredJobs.length === 0 && (
              <p className="empty">
                No matching jobs found.
              </p>
            )}
          </div>

          <p className="muted">
            Showing {filteredJobs.length} of {recentJobs.length}
            {" "}recent jobs returned by the API.
          </p>
        </section>
      </main>
    </div>
  );
}
