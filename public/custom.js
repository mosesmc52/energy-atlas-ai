(function () {
  const GTM_CONTAINER_ID = "GTM-K92P8VMQ";
  const GTM_SCRIPT_ID = "energy-atlas-gtm-script";
  const GTM_NOSCRIPT_ID = "energy-atlas-gtm-noscript";
  const ANALYTICS_MESSAGE_TYPE = "energy_atlas_analytics";

  function trackEvent(payload) {
    window.dataLayer = window.dataLayer || [];
    window.dataLayer.push(payload);
  }

  function ensureGoogleTagManager() {
    if (!document.head || document.getElementById(GTM_SCRIPT_ID)) {
      return;
    }

    trackEvent({ "gtm.start": new Date().getTime(), event: "gtm.js" });

    const script = document.createElement("script");
    script.id = GTM_SCRIPT_ID;
    script.async = true;
    script.src = `https://www.googletagmanager.com/gtm.js?id=${GTM_CONTAINER_ID}`;
    document.head.appendChild(script);
  }

  function ensureGoogleTagManagerNoScript() {
    if (!document.body || document.getElementById(GTM_NOSCRIPT_ID)) {
      return;
    }

    const noscript = document.createElement("noscript");
    noscript.id = GTM_NOSCRIPT_ID;

    const iframe = document.createElement("iframe");
    iframe.src = `https://www.googletagmanager.com/ns.html?id=${GTM_CONTAINER_ID}`;
    iframe.height = "0";
    iframe.width = "0";
    iframe.style.display = "none";
    iframe.style.visibility = "hidden";
    noscript.appendChild(iframe);

    document.body.insertAdjacentElement("afterbegin", noscript);
  }

  window.addEventListener("message", function (event) {
    const payload = event.data;
    if (!payload || payload.type !== ANALYTICS_MESSAGE_TYPE || !payload.event) {
      return;
    }

    const { type, ...analyticsEvent } = payload;
    trackEvent(analyticsEvent);
  });

  ensureGoogleTagManager();
  ensureGoogleTagManagerNoScript();
  window.addEventListener("load", ensureGoogleTagManagerNoScript);
})();
