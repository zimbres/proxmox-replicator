const indicator = document.querySelector("#live-feed");
const stream = indicator ? new EventSource("/events") : null;
if (stream) {
  stream.addEventListener("open", () => { indicator.textContent = "Live updates connected"; });
  stream.addEventListener("error", () => { indicator.textContent = "Reconnecting live updates"; });
  stream.addEventListener("signed-out", () => {
    stream.close();
    indicator.textContent = "Session ended. Sign in again to continue.";
  });
  stream.addEventListener("jobs", event => {
    const jobs = JSON.parse(event.data);
    const ids = new Set(jobs.map(job => job.ID));
    for (const card of document.querySelectorAll("[data-job], [data-deleted-job]")) {
      if (!ids.has(card.dataset.job || card.dataset.deletedJob)) card.remove();
    }
    for (const job of jobs) {
      const archived = document.querySelector('[data-deleted-job="' + CSS.escape(job.ID) + '"]');
      if (archived) {
        archived.querySelector("[data-archived-status]").textContent = job.Status;
        for (const element of archived.querySelectorAll("[data-disable-busy]")) {
          element.disabled = Boolean(job.Running || (job.PurgePending && element.hasAttribute("data-disable-blocked")));
        }
      }
      const card = document.querySelector('[data-job="' + CSS.escape(job.ID) + '"]');
      if (!card) continue;
      card.hidden = job.Deleted;
      if (job.Deleted) continue;
      card.querySelector("[data-status]").textContent = job.Status;
      card.querySelector("[data-generation]").textContent = job.Generation || "None recorded";
      card.querySelector("[data-blocked]").hidden = !job.Blocked;
      const failback = card.querySelector("[data-failback]");
      if (failback) failback.hidden = !job.FailedOver;
      const scheduledRun = card.querySelector("[data-scheduled-run]");
      if (scheduledRun) scheduledRun.textContent = job.NextScheduledRun || "Off";
      card.querySelector("[data-purge-pending]").hidden = !job.PurgePending;
      for (const element of card.querySelectorAll("[data-disable-busy]")) {
        element.disabled = Boolean(job.Running || (job.Blocked && element.hasAttribute("data-disable-blocked")) || (job.PurgePending && !element.closest('form[action="/delete"]')));
      }
      const log = card.querySelector("[data-log]");
      const stamp = JSON.stringify(job.Logs);
      if (log.dataset.stamp === stamp) continue;
      const scroll = log.scrollTop;
      const atEnd = log.scrollHeight - log.clientHeight - scroll < 16;
      const fragment = document.createDocumentFragment();
      for (const entry of job.Logs || []) {
        const line = document.createElement("li");
        const time = document.createElement("time");
        const text = document.createElement("span");
        time.textContent = entry.At;
        text.textContent = entry.Text;
        line.append(time,text);
        fragment.append(line);
      }
      log.replaceChildren(fragment);
      log.dataset.stamp = stamp;
      log.scrollTop = atEnd ? log.scrollHeight : scroll;
    }
  });
}


for (const form of document.querySelectorAll('form[action="/action"]')) {
  form.addEventListener("submit", async event => {
    event.preventDefault();
    const error = document.querySelector("#action-error");
    error.hidden = true;
    const body = new URLSearchParams(new FormData(form, event.submitter));
    const card = form.closest("[data-job]");
    const button = event.submitter;
    button.disabled = true;
    try {
      const response = await fetch("/action", {method:"POST", body, headers:{Accept:"application/json"}});
      if (!response.ok) {
        const type = response.headers.get("Content-Type") || "";
        const result = type.includes("application/json") ? await response.json() : null;
        throw new Error(result?.error || "The action could not be started. Check your session.");
      }
      card.querySelector("[data-log]").parentElement.open = true;
    } catch (reason) {
      error.textContent = reason.message;
      error.hidden = false;
      button.disabled = false;
    }
  });
}
