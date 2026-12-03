let countdownInterval;
const downloadBox = document.getElementById("downloadBox");
const downloadLink = document.getElementById("downloadLink");
const expiryText = document.getElementById("expiryText");

downloadLink.addEventListener("click", function () {
    clearInterval(countdownInterval);
    downloadBox.style.display = "none";
    document.getElementById("statusText").innerText = "Download started. The report is available only once.";
});

document.getElementById("uploadForm").addEventListener("submit", async function (e) {
    e.preventDefault();

    const fileInput = document.getElementById("fileInput");
    const btn = document.getElementById("uploadBtn");
    const statusBox = document.getElementById("statusBox");
    const statusText = document.getElementById("statusText");

    if (!fileInput.files.length) return;

    clearInterval(countdownInterval);
    downloadBox.style.display = "none";
    btn.disabled = true;
    statusBox.className = "alert alert-info";
    statusBox.style.display = "block";
    statusText.innerText = "Uploading to Redis RAM and triggering DAG...";

    const formData = new FormData(this);
    const baseUrl = new URL(this.action).pathname.replace(/\/$/, "");

    try {
        const res = await fetch(this.action, {
            method: "POST",
            body: formData
        });

        if (!res.ok) {
            throw new Error(`Upload failed (${res.status}): ${await res.text()}`);
        }

        const data = await res.json();
        const runId = data.run_id;
        statusText.innerText = `DAG running (Run ID: ${runId}). Waiting for completion...`;

        const interval = setInterval(async () => {
            try {
                const statusRes = await fetch(`${baseUrl}/status/${encodeURIComponent(runId)}`);
                if (!statusRes.ok) {
                    throw new Error(`Could not check DAG status (${statusRes.status}).`);
                }
                const statusData = await statusRes.json();

                if (statusData.state === "success") {
                    clearInterval(interval);
                    btn.disabled = false;
                    fileInput.value = "";
                    if (!Number.isInteger(statusData.expires_in) || statusData.expires_in < 0) {
                        throw new Error("Missing report expiration time.");
                    }
                    if (statusData.expires_in === 0) {
                        statusBox.className = "alert alert-warning";
                        statusText.innerText = "Report expired or is no longer available.";
                        return;
                    }

                    statusBox.className = "alert alert-success";
                    statusText.innerText = "Report ready for download.";
                    downloadLink.href = `${baseUrl}/download/${encodeURIComponent(runId)}`;
                    downloadBox.style.display = "block";
                    const expiresAt = Date.now() + statusData.expires_in * 1000;
                    const updateCountdown = () => {
                        const secondsLeft = Math.max(0, Math.ceil((expiresAt - Date.now()) / 1000));
                        if (secondsLeft === 0) {
                            clearInterval(countdownInterval);
                            downloadBox.style.display = "none";
                            statusBox.className = "alert alert-warning";
                            statusText.innerText = "Report expired or is no longer available.";
                            return;
                        }
                        expiryText.innerText = `Expires in ${Math.floor(secondsLeft / 60)}:${String(secondsLeft % 60).padStart(2, "0")}`;
                    };
                    updateCountdown();
                    countdownInterval = setInterval(updateCountdown, 1000);
                } else if (statusData.state === "failed") {
                    clearInterval(interval);
                    statusBox.className = "alert alert-danger";
                    statusText.innerText = "DAG failed. Check Airflow task logs.";
                    btn.disabled = false;
                }
            } catch (err) {
                clearInterval(interval);
                statusBox.className = "alert alert-danger";
                statusText.innerText = err.message;
                btn.disabled = false;
            }
        }, 2000);

    } catch (err) {
        statusBox.className = "alert alert-danger";
        statusText.innerText = err.message;
        btn.disabled = false;
    }
});
