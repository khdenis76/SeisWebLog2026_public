/* SWL_VERSION_CHECKER_V2
 * Browser-side API for core.views_version.version_status.
 * One request per page; the server already caches remote version checks.
 */
(function () {
    "use strict";
    let task = null;

    function textElement(tag, text, className) {
        const element = document.createElement(tag);
        element.textContent = text;
        if (className) element.className = className;
        return element;
    }

    function ensureToast() {
        let toast = document.getElementById("versionToast");
        let body = document.getElementById("versionToastBody");
        if (toast && body && toast.contains(body)) {
            return { toast, body };
        }
        // Support pages which don't have the shared toast partial.
        let container = document.getElementById("versionToastContainer");
        if (!container) {
            container = document.createElement("div");
            container.id = "versionToastContainer";
            container.className = "toast-container position-fixed bottom-0 end-0 p-3";
            container.style.zIndex = "1100";
            document.body.appendChild(container);
        }
        toast = document.createElement("div");
        toast.id = "swl-version-update-toast";
        toast.className = "toast shadow";
        toast.setAttribute("role", "alert");
        toast.setAttribute("aria-live", "polite");
        toast.setAttribute("aria-atomic", "true");
        const header = document.createElement("div");
        header.className = "toast-header";
        header.appendChild(textElement("strong", "Update available", "me-auto"));
        const close = document.createElement("button");
        close.type = "button";
        close.className = "btn-close";
        close.setAttribute("aria-label", "Close");
        close.setAttribute("data-bs-dismiss", "toast");
        header.appendChild(close);
        body = document.createElement("div");
        body.id = "swl-version-update-toast-body";
        body.className = "toast-body";
        toast.append(header, body);
        container.appendChild(toast);
        return { toast, body };
    }

    function showUpdateToast(local, remote, delay) {
        const { toast, body } = ensureToast();
        const note = textElement("p", "Close SeisWebLog and use your normal update launcher.", "small mb-0 mt-2");
        body.replaceChildren(
            textElement("div", "A newer SeisWebLog version is available.", "fw-semibold mb-2"),
            textElement("div", "Installed: " + local, "small"),
            textElement("div", "Latest: " + remote, "small"),
            note
        );

        const Toast = window.bootstrap && window.bootstrap.Toast;
        if (Toast) {
            const options = { delay, autohide: delay > 0 };
            const instance = typeof Toast.getOrCreateInstance === "function"
                ? Toast.getOrCreateInstance(toast, options)
                : new Toast(toast, options);
            instance.show();
            return;
        }
        // Version checking must also work when Bootstrap's JS CDN is offline.
        toast.classList.remove("hide");
        toast.classList.add("show");
        const close = toast.querySelector('[data-bs-dismiss="toast"]');
        if (close) close.addEventListener("click", () => toast.classList.remove("show"), { once: true });
        if (delay > 0) window.setTimeout(() => toast.classList.remove("show"), delay);
    }

    async function check(options) {
        let response;
        try {
            response = await fetch(options.endpoint, {
                method: "GET",
                credentials: "same-origin",
                cache: "no-store",
                headers: { "X-Requested-With": "XMLHttpRequest", "Accept": "application/json" }
            });
        } catch (error) {
            // An internet/connection outage is routine on an offshore vessel.
            console.debug("SeisWebLog version check unavailable:", error);
            return;
        }
        if (!response.ok) {
            console.warn("SeisWebLog version endpoint returned HTTP " + response.status);
            return;
        }
        try {
            const data = await response.json();
            if (!data || data.ok === false) return;
            // Current Django API: new_available/local/remote.
            // Also support older update_available/local_version/remote_version.
            const available = typeof data.new_available === "boolean"
                ? data.new_available
                : data.update_available === true;
            if (!available) return;
            const local = String(data.local ?? data.local_version ?? "Unknown");
            const remote = String(data.remote ?? data.remote_version ?? "Unknown");
            showUpdateToast(local, remote, options.toastDelay);
        } catch (error) {
            console.warn("SeisWebLog version response could not be processed:", error);
        }
    }

    function init(options = {}) {
        if (task) return task;
        const settings = {
            endpoint: options.endpoint || "/api/version/",
            toastDelay: Number.isFinite(options.toastDelay) && options.toastDelay >= 0 ? options.toastDelay : 12000
        };
        task = new Promise(resolve => {
            const run = () => resolve(check(settings));
            if (document.readyState === "loading") {
                document.addEventListener("DOMContentLoaded", run, { once: true });
            } else {
                run();
            }
        });
        return task;
    }

    window.VersionChecker = Object.freeze({ init });
})();
