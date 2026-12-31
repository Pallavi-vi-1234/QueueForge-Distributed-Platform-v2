
import { useEffect, useState } from "react";

const API = "https://queueforge-distributed-platform-v2.onrender.com";
export default function App() {
  const [health, setHealth] = useState("Checking...");
  const [stats, setStats] = useState({
    total: 0, queued: 0, scheduled: 0,
    processing: 0, completed: 0, failed: 0
  });
  const [recentJobs, setRecentJobs] = useState([]);
  const [filename, setFilename] = useState("");
  const [jobId, setJobId] = useState("");
  const [job, setJob] = useState(null);
  const [loading, setLoading] = useState(false);
  const [message, setMessage] = useState("");

  async function refreshDashboard() {
    try {
      const [healthResponse, statsResponse, jobsResponse] =
        await Promise.all([
          fetch(`${API}/health`),
          fetch(`${API}/stats`),
          fetch(`${API}/jobs`)
        ]);

      if (!healthResponse.ok || !statsResponse.ok || !jobsResponse.ok) {
        throw new Error("Dashboard data unavailable");
      }

      const healthData = await healthResponse.json();
      const statsData = await statsResponse.json();
      const jobsData = await jobsResponse.json();

      setHealth(healthData.status);
      setStats(statsData);
      setRecentJobs(jobsData.jobs || []);
    } catch {
      setHealth("Disconnected");
    }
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
    if (!filename.trim()) return;

    setLoading(true);
    setMessage("");
    setJob(null);

    try {
      const response = await fetch(`${API}/jobs`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          task_name: "process_file",
          payload: { filename: filename.trim() }
        })
      });

      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || "Could not create job");

      setJobId(data.job_id);
      setJob(data);
      setMessage("Job submitted successfully!");
      setFilename("");
      refreshDashboard();
    } catch (error) {
      setMessage(error.message);
    } finally {
      setLoading(false);
    }
  }

  async function checkJob() {
    if (!jobId.trim()) return;

    try {
      const response = await fetch(`${API}/jobs/${jobId.trim()}`);
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || "Job not found");

      setJob(data);
      setMessage("Job status refreshed.");
      refreshDashboard();
    } catch (error) {
      setMessage(error.message);
    }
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

  return (
    <div className="app">
      <style>{`
        * { box-sizing: border-box; }
        body { margin: 0; background: #0b1020; color: #edf2ff; font-family: Arial, sans-serif; }
        .app { min-height: 100vh; }
        .sidebar { width: 230px; background: #10182b; border-right: 1px solid #26334d; padding: 30px 20px; position: fixed; top: 0; bottom: 0; }
        .logo { font-size: 23px; font-weight: 800; color: #7c9cff; margin-bottom: 48px; }
        .nav { padding: 13px; border-radius: 9px; background: #202e4c; color: white; font-size: 14px; }
        .main { margin-left: 230px; padding: 42px; max-width: 1250px; }
        .top { display: flex; justify-content: space-between; align-items: center; gap: 15px; flex-wrap: wrap; }
        h1 { margin: 0 0 9px; font-size: 30px; }
        .muted { color: #93a3bf; font-size: 14px; }
        .status { border: 1px solid #34415c; border-radius: 30px; padding: 10px 15px; font-size: 13px; }
        .cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 18px; margin: 35px 0; }
        .card { background: #141f35; border: 1px solid #263550; border-radius: 14px; padding: 22px; }
        .card h3 { color: #9eacc5; font-size: 13px; font-weight: 500; margin: 0 0 16px; }
        .value { font-size: 27px; font-weight: 700; }
        .section { margin-top: 25px; }
        .section h2 { font-size: 19px; margin-bottom: 17px; }
        input { width: 100%; background: #0d1629; border: 1px solid #354461; color: white; border-radius: 8px; padding: 14px; outline: none; margin: 10px 0 14px; }
        button { background: #5579f7; color: white; border: 0; padding: 13px 19px; border-radius: 8px; cursor: pointer; font-weight: 600; }
        button:disabled { opacity: .6; cursor: wait; }
        .result { margin-top: 17px; padding: 16px; background: #0d1629; border-radius: 9px; overflow-wrap: anywhere; }
        .message { color: #9eb7ff; margin-top: 15px; font-size: 14px; }
        .jobrow { display: flex; gap: 12px; flex-wrap: wrap; }
        .jobrow input { flex: 1; min-width: 200px; }
        .table-wrap { overflow-x: auto; }
        table { width: 100%; border-collapse: collapse; min-width: 650px; text-align: left; }
        th, td { padding: 14px 12px; border-bottom: 1px solid #293750; font-size: 13px; }
        th { color: #93a3bf; font-weight: 500; }
        td { color: #e1e9fa; }
        .job-id { max-width: 190px; overflow-wrap: anywhere; color: #9eb7ff; }
        .job-status { font-weight: 700; text-transform: capitalize; }
        .empty { color: #93a3bf; padding: 20px 0; font-size: 14px; }
        @media(max-width: 750px) {
          .sidebar { position: static; width: 100%; padding: 18px; }
          .logo { margin-bottom: 15px; }
          .main { margin: 0; padding: 22px; }
          .cards { grid-template-columns: repeat(2, 1fr); }
        }
      `}</style>

      <aside className="sidebar">
        <div className="logo">◈ QueueForge</div>
        <div className="nav">▦ &nbsp; Dashboard</div>
        <p className="muted" style={{ marginTop: 25 }}>JOB MANAGEMENT</p>
        <p className="muted">Create and monitor jobs</p>
      </aside>

      <main className="main">
        <div className="top">
          <div>
            <h1>Dashboard</h1>
            <div className="muted">Live background job processing statistics.</div>
          </div>
          <div className="status">API: <strong>{health}</strong></div>
        </div>

        <div className="cards">
          {cards.map(([label, value]) => (
            <div className="card" key={label}>
              <h3>{label.toUpperCase()}</h3>
              <div className="value">{value}</div>
            </div>
          ))}
        </div>

        <p className="muted">Statistics and recent jobs refresh automatically every 5 seconds.</p>

        <section className="section card">
          <h2>Create a new job</h2>
          <p className="muted">Submit a file-processing task to the worker.</p>
          <form onSubmit={createJob}>
            <label>File name</label>
            <input
              value={filename}
              onChange={(e) => setFilename(e.target.value)}
              placeholder="example.pdf"
            />
            <button disabled={loading}>
              {loading ? "Submitting..." : "＋ Submit Job"}
            </button>
          </form>
          {message && <div className="message">{message}</div>}
          {job && (
            <div className="result">
              <strong>Latest job</strong>
              <p>Job ID: {job.job_id}</p>
              <p>Status: {job.status}</p>
            </div>
          )}
        </section>

        <section className="section card">
          <h2>Check job status</h2>
          <p className="muted">Enter a job ID to check its latest status.</p>
          <div className="jobrow">
            <input
              value={jobId}
              onChange={(e) => setJobId(e.target.value)}
              placeholder="Paste job ID here"
            />
            <button onClick={checkJob}>Check Status</button>
          </div>
          {job && (
            <div className="result">
              <p><strong>Job status:</strong> {job.status}</p>
              <p><strong>Attempts:</strong> {job.attempts ?? "Not available"}</p>
              <p><strong>Job ID:</strong> {job.job_id}</p>
            </div>
          )}
        </section>

        <section className="section card">
          <h2>Recent Jobs</h2>
          <p className="muted">Latest 10 jobs submitted to QueueForge.</p>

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
                {recentJobs.map((item) => (
                  <tr key={item.job_id}>
                    <td>{item.payload?.filename || "—"}</td>
                    <td>{item.task_name || "—"}</td>
                    <td>
                      <span
                        className="job-status"
                        style={{ color: statusColor[item.status] || "#edf2ff" }}
                      >
                        {item.status || "Unknown"}
                      </span>
                    </td>
                    <td>{item.attempts ?? "—"}</td>
                    <td className="job-id">{item.job_id}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {recentJobs.length === 0 && (
              <p className="empty">No jobs found yet.</p>
            )}
          </div>
        </section>
      </main>
    </div>
  );
}
