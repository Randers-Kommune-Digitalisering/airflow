let countdownInterval;
const downloadBox = document.getElementById("downloadBox");
const downloadLink = document.getElementById("downloadLink");
const expiryText = document.getElementById("expiryText");
const progressBox = document.getElementById("progressBox");
const progressBar = document.getElementById("progressBar");

downloadLink.addEventListener("click", function () {
    clearInterval(countdownInterval);
    downloadBox.style.display = "none";
    progressBox.style.display = "none";
    document.getElementById("statusText").innerText = "Download startet på din pc. Rapporten er kun tilgængelig én gang.";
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
    statusText.innerText = "Uploader input-filen og starter jobbet...";

    const formData = new FormData(this);
    const baseUrl = new URL(this.action).pathname.replace(/\/$/, "");

    try {
        const res = await fetch(this.action, { method: "POST", body: formData });
        if (!res.ok) {
            throw new Error(`Upload failed (${res.status}): ${await res.text()}`);
        }

        const { run_id: runId } = await res.json();
        statusText.innerText = "Venter på jobbet starter...";

        const interval = setInterval(async () => {
            try {
                const statusRes = await fetch(`${baseUrl}/status/${encodeURIComponent(runId)}`);
                if (!statusRes.ok) {
                    throw new Error(`Could not check DAG status (${statusRes.status}).`);
                }
                const statusData = await statusRes.json();

                if (statusData.state === "success") {
                    clearInterval(interval);
                    progressBox.style.display = "none";
                    btn.disabled = false;
                    fileInput.value = "";
                    if (!Number.isInteger(statusData.expires_in) || statusData.expires_in < 0) {
                        throw new Error("Missing report expiration time.");
                    }
                    if (statusData.expires_in === 0) {
                        statusBox.className = "alert alert-warning";
                        statusText.innerText = "Rapport udløbet eller ikke længere tilgængelig.";
                        return;
                    }

                    statusBox.className = "alert alert-success";
                    statusText.innerText = "Rapport klar til download.";
                    downloadLink.href = `${baseUrl}/download/${encodeURIComponent(runId)}`;
                    downloadBox.style.display = "block";
                    const expiresAt = Date.now() + statusData.expires_in * 1000;
                    const updateCountdown = () => {
                        const secondsLeft = Math.max(0, Math.ceil((expiresAt - Date.now()) / 1000));
                        if (secondsLeft === 0) {
                            clearInterval(countdownInterval);
                            downloadBox.style.display = "none";
                            statusBox.className = "alert alert-warning";
                            statusText.innerText = "Rapport udløbet eller ikke længere tilgængelig.";
                            return;
                        }
                        expiryText.innerText = `Udløber om ${Math.floor(secondsLeft / 60)}:${String(secondsLeft % 60).padStart(2, "0")}`;
                    };
                    updateCountdown();
                    countdownInterval = setInterval(updateCountdown, 1000);
                } else if (statusData.state === "failed") {
                    clearInterval(interval);
                    progressBox.style.display = "none";
                    statusBox.className = "alert alert-danger";
                    const contactLink = document.createElement("a");
                    contactLink.href = "mailto:udvikling@randers.dk";
                    contactLink.textContent = "udvikling@randers.dk";
                    statusText.replaceChildren(
                        document.createTextNode("Job fejlet. Kontakt: "),
                        contactLink,
                        document.createTextNode(".")
                    );
                    btn.disabled = false;
                } else if (statusData.state === "running" && statusData.progress) {
                    const { completed, total } = statusData.progress;
                    if (!Number.isInteger(completed) || !Number.isInteger(total) || total < 1 ||
                        completed < 0 || completed > total) {
                        throw new Error("Invalid processing progress.");
                    }
                    const percent = Math.floor(completed / total * 100);
                    progressBox.style.display = "block";
                    progressBox.setAttribute("aria-valuenow", percent);
                    progressBar.style.width = `${percent}%`;
                    statusText.innerText = `Processed CPR ${completed}/${total} (${percent}%).`;
                } else if (statusData.state === "running" || statusData.state === "queued") {
                    statusText.innerText = "Venter på behandling...";
                }
            } catch (err) {
                clearInterval(interval);
                progressBox.style.display = "none";
                statusBox.className = "alert alert-danger";
                statusText.innerText = err.message;
                btn.disabled = false;
            }
        }, 2000);
    } catch (err) {
        progressBox.style.display = "none";
        statusBox.className = "alert alert-danger";
        statusText.innerText = err.message;
        btn.disabled = false;
    }
});
