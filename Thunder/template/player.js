/**
 * Player page chrome: theme, external-player drawer, clipboard and download
 * feedback. Playback itself belongs to <movi-player>.
 */
(() => {
  "use strict";

  const config = window.__CINEMA_CONFIG__ || {};
  const streamUrl = config.src || "";
  const mimeType = config.mimeType || "";
  const fileName = config.fileName || document.title || "media";

  const THEME_STORAGE_KEY = "theme-preference";
  const TOAST_VISIBLE_MS = 2000;

  const player = document.getElementById("player");
  const playerFallback = document.getElementById("playerFallback");
  const compatibleHlsPlayer = document.getElementById("compatibleHlsPlayer");
  const playCompatibleHls = document.getElementById("playCompatibleHls");

  // Opt-in browser diagnostics: append ?debug=1 to the player page.
  // Never include stream URLs, filenames, tokens, or request headers in this panel.
  const playerDebug = new URLSearchParams(window.location.search).get("debug") === "1";
  let debugPanel = null;
  const debugLog = (label, detail = "") => {
    if (!playerDebug) return;
    if (!debugPanel) {
      debugPanel = document.createElement("pre");
      debugPanel.id = "playerDebug";
      debugPanel.setAttribute("role", "status");
      debugPanel.style.cssText = "margin:12px;padding:10px;max-height:32vh;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;background:#111;color:#b8f7c5;border:1px solid #555;border-radius:8px;font:12px/1.45 monospace";
      (document.querySelector(".screen") || document.body).appendChild(debugPanel);
    }
    const line = new Date().toISOString().slice(11, 23) + " " + label +
      (detail ? " — " + String(detail).slice(0, 240) : "");
    debugPanel.textContent += (debugPanel.textContent ? "\n" : "") + line;
  };
  if (playerDebug) {
    debugLog("diagnostics enabled", "secureContext=" + window.isSecureContext +
      ", WebCodecs=" + Boolean(window.VideoDecoder && window.AudioDecoder) +
      ", wasm=" + typeof WebAssembly + ", userAgent=" + navigator.userAgent);
    window.addEventListener("error", (event) => {
      debugLog("window error", event.message || "resource/script error");
    });
    window.addEventListener("unhandledrejection", (event) => {
      const reason = event.reason;
      debugLog("unhandled rejection", reason && reason.message ? reason.message : String(reason || "unknown"));
    });
  }
  const copyBtn = document.getElementById("copyBtn");
  const downloadBtn = document.getElementById("downloadBtn");
  const playersToggle = document.getElementById("playersToggle");
  const drawerPanel = document.getElementById("drawerPanel");
  const toastStack = document.getElementById("toastStack");
  const themeToggle = document.getElementById("themeToggle");
  const androidGroup = document.getElementById("androidGroup");
  const iosGroup = document.getElementById("iosGroup");
  const desktopGroup = document.getElementById("desktopGroup");

  const prefersReducedMotion = () =>
    window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  const showToast = (message, kind = "default") => {
    if (!toastStack) return;
    const toast = document.createElement("div");
    toast.className = `toast ${kind}`;
    toast.textContent = message;
    toastStack.appendChild(toast);
    setTimeout(() => {
      toast.style.animation = "toastExit 0.3s ease forwards";
      setTimeout(() => toast.remove(), 300);
    }, TOAST_VISIBLE_MS);
  };

  // ── Theme ────────────────────────────────────────────────────────────────
  const systemTheme = () =>
    window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark";

  const readStoredTheme = () => {
    try {
      return localStorage.getItem(THEME_STORAGE_KEY);
    } catch {
      return null;
    }
  };

  const applyTheme = (theme, persist = false) => {
    document.documentElement.setAttribute("data-theme", theme);
    // The player styles its own shadow DOM, so it needs the theme passed in.
    player?.setAttribute("theme", theme);
    // The icon is the only visual cue, so the name carries the state too.
    themeToggle?.setAttribute(
      "aria-label",
      theme === "dark" ? "Switch to light theme" : "Switch to dark theme",
    );
    if (!persist) return;
    try {
      localStorage.setItem(THEME_STORAGE_KEY, theme);
    } catch {
      /* storage unavailable; the in-page theme still applies */
    }
  };

  const initTheme = () => applyTheme(readStoredTheme() || systemTheme());

  const toggleTheme = () => {
    const current = document.documentElement.getAttribute("data-theme") || "dark";
    applyTheme(current === "dark" ? "light" : "dark", true);
  };

  const lightModeQuery = window.matchMedia("(prefers-color-scheme: light)");
  const onSystemThemeChange = (event) => {
    // Only follow the OS when the visitor has not chosen explicitly.
    if (!readStoredTheme()) applyTheme(event.matches ? "light" : "dark");
  };

  if (typeof lightModeQuery.addEventListener === "function") {
    lightModeQuery.addEventListener("change", onSystemThemeChange);
  } else if (typeof lightModeQuery.addListener === "function") {
    lightModeQuery.addListener(onSystemThemeChange);
  }
  themeToggle?.addEventListener("click", toggleTheme);

  // ── Playback failures and first-frame verification ──────────────────────
  const PLAYER_FALLBACK_DELAY_MS = 20000;
  const FRAME_STALL_DELAY_MS = 15000;
  let playbackFailed = false;
  let fallbackTimer = null;
  let stallTimer = null;
  let firstFrameRendered = false;
  let videoElement = null;

  // Movi's custom element proxies the HTMLVideoElement API while rendering
  // its normal (non-HLS) path to canvas; inspect the element, not shadow DOM.
  const getVideoElement = () => player;
  const frameCount = (video) => {
    if (!video) return 0;
    const quality = typeof video.getVideoPlaybackQuality === "function" ? video.getVideoPlaybackQuality() : null;
    return Number(quality?.totalVideoFrames || video.webkitDecodedFrameCount || 0);
  };
  const safeMediaInfo = () => {
    try {
      return player?.player?.getMediaInfo?.() || "not available yet";
    } catch (error) {
      return "media info error: " + (error?.message || String(error));
    }
  };
  const safeStats = () => {
    try {
      return player?.player?.getStats?.() || "not available";
    } catch {
      return "not available";
    }
  };
  const mediaSnapshot = () => {
    const video = getVideoElement();
    const error = video?.error;
    const core = player?.player;
    let softwareDecoder = "unknown";
    try {
      if (typeof core?.isSoftwareDecoding === "function") {
        softwareDecoder = core.isSoftwareDecoding() ? "software (FFmpeg/WASM)" : "hardware/WebCodecs or pending";
      }
    } catch {
      softwareDecoder = "query failed";
    }
    return {
      videoFound: Boolean(video),
      dimensions: video ? video.videoWidth + "x" + video.videoHeight : "unavailable",
      readyState: video?.readyState ?? "unavailable",
      networkState: video?.networkState ?? "unavailable",
      currentTime: Number.isFinite(video?.currentTime) ? video.currentTime.toFixed(2) : "unavailable",
      frameCount: frameCount(video),
      mediaError: error ? "code=" + error.code + (error.message ? " " + error.message : "") : "none",
      decoderMode: softwareDecoder,
      mediaInfo: safeMediaInfo(),
      stats: safeStats(),
    };
  };
  const revealFallback = (reason = "No video frame was rendered in this browser.") => {
    if (fallbackTimer !== null) clearTimeout(fallbackTimer);
    if (stallTimer !== null) clearTimeout(stallTimer);
    fallbackTimer = null;
    stallTimer = null;
    if (player) player.hidden = true;
    const message = document.getElementById("playerFallbackMessage");
    if (message) message.textContent = reason;
    if (playerFallback) playerFallback.hidden = false;
    debugLog("fallback shown", reason);
  };
  const markFirstFrame = (source) => {
    if (firstFrameRendered) return;
    firstFrameRendered = true;
    if (fallbackTimer !== null) clearTimeout(fallbackTimer);
    fallbackTimer = null;
    debugLog("FIRST VIDEO FRAME RENDERED", source + "; " + JSON.stringify(mediaSnapshot()));
  };
  const watchRenderedFrames = () => {
    const video = getVideoElement();
    if (!video) {
      debugLog("video element not exposed", "movi-player shadow root has no accessible video element");
      return;
    }
    const initialCount = frameCount(video);
    if (initialCount > 0) debugLog("decoded frames already available", String(initialCount));
    if (typeof video.requestVideoFrameCallback === "function") {
      const onFrame = (_now, metadata) => {
        markFirstFrame("requestVideoFrameCallback presentedFrames=" + (metadata?.presentedFrames ?? "unknown"));
        video.requestVideoFrameCallback(onFrame);
      };
      if (!video.__thunderFrameObserver) {
        video.__thunderFrameObserver = true;
        video.requestVideoFrameCallback(onFrame);
      }
      debugLog("frame observer", "requestVideoFrameCallback available");
    } else {
      debugLog("frame observer", "requestVideoFrameCallback unavailable; decoded-frame counter is diagnostic only");
      const poll = () => {
        if (!video.isConnected || firstFrameRendered) return;
        const count = frameCount(video);
        if (count > 0) markFirstFrame("decoded frame counter=" + count);
        else setTimeout(poll, 1000);
      };
      setTimeout(poll, 1000);
    }
  };
  const startFrameStallWatch = () => {
    if (stallTimer !== null) clearTimeout(stallTimer);
    const countAtStart = frameCount(getVideoElement());
    stallTimer = setTimeout(() => {
      const video = getVideoElement();
      const countNow = frameCount(video);
      if (countNow <= countAtStart && video && !video.paused && !video.ended) {
        debugLog("frame stall timeout", JSON.stringify(mediaSnapshot()));
        revealFallback("Playback stopped producing video frames. This browser may not support this HEVC stream; open it in VLC, Infuse or another external player.");
      }
    }, FRAME_STALL_DELAY_MS);
  };

  if (playerDebug) {
    const probe = document.createElement("video");
    debugLog("browser codec capabilities",
      "WebCodecs VideoDecoder=" + Boolean(window.VideoDecoder) +
      ", HEVC MP4 canPlayType=" + (probe.canPlayType('video/mp4; codecs="hvc1"') || "no") +
      ", HEVC QuickTime canPlayType=" + (probe.canPlayType('video/quicktime; codecs="hvc1"') || "no") +
      ", secureContext=" + window.isSecureContext);
  }
  player?.addEventListener("nativefallback", () => {
    debugLog("nativefallback");
    showToast("This browser handles the file natively; some tracks may be unavailable.");
  });
  player?.addEventListener("error", () => {
    const mediaError = player.error;
    debugLog("media error", mediaError ? "code=" + mediaError.code + " message=" + (mediaError.message || "") : "no MediaError details");
    showToast("Playback failed. Try an external player below.", "error");
  });
  player?.addEventListener("errordisplay", (event) => {
    const detail = event.detail || {};
    debugLog("player errordisplay", [detail.title, detail.message, "canRetry=" + Boolean(detail.canRetry), "canTrySoftware=" + Boolean(detail.canTrySoftware)].filter(Boolean).join("; "));
    if (detail.canRetry) return;
    playbackFailed = true;
    revealFallback((detail.title || "Playback error") + (detail.message ? ": " + detail.message : ". Try an external player."));
  });
  for (const eventName of ["loadstart", "loadedmetadata", "loadeddata", "canplay", "playing", "waiting", "stalled", "seeking", "seeked", "ended", "statechange"]) {
    player?.addEventListener(eventName, (event) => {
      const detail = eventName === "statechange" ? event.detail : "";
      debugLog("player " + eventName, detail && typeof detail === "object" ? JSON.stringify(detail) : detail);
      if (eventName === "loadedmetadata" || eventName === "loadeddata" || eventName === "canplay" || eventName === "playing") watchRenderedFrames();
      if (eventName === "waiting" || eventName === "stalled") startFrameStallWatch();
      if (eventName === "playing" && stallTimer !== null) {
        clearTimeout(stallTimer);
        stallTimer = null;
      }
    });
  }
  document.getElementById("retrySoftwareDecoder")?.addEventListener("click", () => {
    if (!player || !streamUrl) return;
    firstFrameRendered = false;
    playbackFailed = false;
    if (fallbackTimer !== null) clearTimeout(fallbackTimer);
    if (stallTimer !== null) clearTimeout(stallTimer);
    fallbackTimer = setTimeout(() => {
      if (!firstFrameRendered) {
        debugLog("software retry first-frame timeout", JSON.stringify(mediaSnapshot()));
        revealFallback("Software decoding also failed to render a frame. Please use an external player.");
      }
    }, PLAYER_FALLBACK_DELAY_MS);
    player.hidden = false;
    if (playerFallback) playerFallback.hidden = true;
    player.setAttribute("sw", "true");
    player.setAttribute("src", streamUrl);
    if (typeof player.load === "function") player.load();
    debugLog("software decoder retry requested", "sw=true");
  });

  const moviScript = document.getElementById("moviPlayerScript");
  moviScript?.addEventListener("load", () => debugLog("Movi module loaded"));
  moviScript?.addEventListener("error", () => {
    debugLog("Movi module failed to load");
    playbackFailed = true;
    revealFallback("The browser could not load the playback engine. Try an external player.");
  });
  if (player) {
    fallbackTimer = setTimeout(() => {
      if (!firstFrameRendered) {
        playbackFailed = true;
        debugLog("first-frame startup timeout", JSON.stringify(mediaSnapshot()));
        revealFallback("The player did not render a video frame. This browser may not support this HEVC profile; open it in an external player.");
      }
    }, PLAYER_FALLBACK_DELAY_MS);
    const onPlayerReady = () => {
      debugLog("custom element ready", "movi-player version=" + (player.version || "unknown"));\n      try { if (playerDebug) localStorage.setItem("movi-debug", "true"); } catch { /* storage may be blocked */ }
      debugLog("decoder diagnostics", JSON.stringify(mediaSnapshot()));
      setTimeout(() => { addTrackButtons(); watchRenderedFrames(); }, 0);
    };
    if (customElements.get("movi-player")) onPlayerReady();
    else customElements.whenDefined("movi-player").then(() => setTimeout(onPlayerReady, 0)).catch((error) => {
      debugLog("custom element registration failed", error && error.message);
      revealFallback("The playback component could not initialize. Try an external player.");
    });
  }

  // ── On-demand iPhone-compatible HLS ──────────────────────────────────────
  playCompatibleHls?.addEventListener("click", async () => {
    if (!compatibleHlsPlayer || !config.hlsUrl) return;
    playCompatibleHls.disabled = true;
    playCompatibleHls.textContent = "Preparing compatible stream…";
    debugLog("HLS fallback requested", "server-side H.264/AAC transcode; original remains untouched");
    if (player) player.hidden = true;
    if (playerFallback) playerFallback.hidden = true;
    compatibleHlsPlayer.hidden = false;
    compatibleHlsPlayer.src = config.hlsUrl;
    compatibleHlsPlayer.load();
    try {
      await compatibleHlsPlayer.play();
      debugLog("HLS playback started", "native HLS media element");
    } catch (error) {
      debugLog("HLS play rejected", error?.message || String(error));
      playCompatibleHls.disabled = false;
      playCompatibleHls.textContent = "Retry iPhone-compatible HLS";
      if (playerFallback) playerFallback.hidden = false;
      compatibleHlsPlayer.hidden = true;
      showToast("The compatible stream is preparing. Tap retry in a few seconds.", "error");
    }
  });
  compatibleHlsPlayer?.addEventListener("error", () => {
    const error = compatibleHlsPlayer.error;
    debugLog("HLS media error", error ? "code=" + error.code + " message=" + (error.message || "") : "unknown");
    if (playCompatibleHls) {
      playCompatibleHls.disabled = false;
      playCompatibleHls.textContent = "Retry iPhone-compatible HLS";
    }
    if (playerFallback) playerFallback.hidden = false;
    compatibleHlsPlayer.hidden = true;
    showToast("Compatible HLS playback failed. Try an external player.", "error");
  });
  compatibleHlsPlayer?.addEventListener("playing", () => {
    debugLog("HLS first playback", "native HLS video element entered playing state");
  });

  // ── Track buttons ────────────────────────────────────────────────────────
  /**
   * movi hides its track buttons in a tray below 721px, and a control anchored
   * `before: "cc"` goes into that tray too. Anchoring before `more` keeps these
   * in the always-visible part of the bar. They open movi's own menus, so the
   * track lists cannot drift from what the player knows.
   */
  const TRACK_BUTTONS = [
    {
      id: "thunder-audio-track",
      label: "Audio track",
      title: "Audio track",
      selector: ".movi-audio-track-btn",
      icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 14v-4a2 2 0 0 1 2-2h2l4-4v16l-4-4H6a2 2 0 0 1-2-2z"/><path d="M16 8.5a5 5 0 0 1 0 7"/><path d="M19 6a9 9 0 0 1 0 12"/></svg>',
    },
    {
      id: "thunder-subtitles",
      label: "Subtitles",
      title: "Subtitles and captions",
      selector: ".movi-subtitle-track-btn",
      videoOnly: true,
      icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M7 13h4M13 13h4M7 16h6"/></svg>',
    },
  ];

  const addedControls = new Set();
  let boundTextTracks = null;

  const bindTextTracks = () => {
    const tracks = player?.textTracks;
    if (!tracks || tracks === boundTextTracks || typeof tracks.addEventListener !== "function") return;
    boundTextTracks = tracks;
    tracks.addEventListener("addtrack", addTrackButtons);
  };

  const addTrackButtons = () => {
    if (typeof player?.addControl !== "function") return;
    bindTextTracks();
    const root = player.shadowRoot;
    if (!root) return;

    for (const spec of TRACK_BUTTONS) {
      if (addedControls.has(spec.id)) continue;
      if (spec.videoOnly && config.isAudio && !(player.textTracks?.length > 0)) continue;
      // Nothing to open if the file has no track of this kind.
      if (!root.querySelector(spec.selector)) continue;
      try {
        player.addControl({
          id: spec.id,
          label: spec.label,
          title: spec.title,
          icon: spec.icon,
          before: "more",
          placement: "bar",
          onSelect: () => root.querySelector(spec.selector)?.click(),
        });
        addedControls.add(spec.id);
      } catch {
        /* a control that will not register must not break the page */
      }
    }
  };

  player?.addEventListener("loadedmetadata", addTrackButtons);

  // ── External players ─────────────────────────────────────────────────────
  /** Removes the player groups (and OS-specific links) that do not apply here. */
  const prunePlayerGroups = () => {
    const userAgent = navigator.userAgent;
    const isAndroid = /android/i.test(userAgent);
    const isIOS = /iphone|ipad|ipod/i.test(userAgent) ||
      (/macintosh/i.test(userAgent) && navigator.maxTouchPoints > 1);
    const isMac = /macintosh|mac os x/i.test(userAgent) && !isIOS;
    const isWindows = /windows/i.test(userAgent);

    if (isAndroid) {
      iosGroup?.remove();
      desktopGroup?.remove();
      return;
    }
    if (isIOS) {
      androidGroup?.remove();
      desktopGroup?.remove();
      return;
    }
    androidGroup?.remove();
    iosGroup?.remove();
    desktopGroup?.querySelectorAll(".player-link").forEach((link) => {
      const os = link.dataset.os;
      if ((os === "mac" && !isMac) || (os === "windows" && !isWindows)) link.remove();
    });
  };

  /** The Android intent `type=` value, taken from the server's classification. */
  const intentType = (mime) => {
    if (config.isAudio) return "audio/*";
    if (config.isVideo) return "video/*";
    const normalized = String(mime || "").trim().toLowerCase();
    if (normalized.startsWith("audio/")) return "audio/*";
    if (normalized.startsWith("video/")) return "video/*";
    return "";
  };

  const absoluteStreamUrl = () => {
    try {
      return new URL(streamUrl, window.location.href).href;
    } catch {
      return streamUrl;
    }
  };

  /** Splits a URL into its scheme and a scheme-less form for intent:// URIs. */
  const splitUrl = (url) => {
    const parsed = new URL(url, window.location.href);
    return {
      scheme: parsed.protocol.replace(":", "") || "https",
      noScheme: parsed.href.replace(/^[a-z][a-z0-9+.-]*:\/\//i, "").replace(/#/g, "%23"),
    };
  };

  const buildAndroidIntent = ({ packageName, title = fileName, fallbackURL }) => {
    const { scheme, noScheme } = splitUrl(absoluteStreamUrl());
    const type = intentType(mimeType);
    const parts = [
      `intent://${noScheme}#Intent`,
      `scheme=${encodeURIComponent(scheme)}`,
      "action=android.intent.action.VIEW",
    ];
    if (type) parts.push(`type=${type}`);
    if (packageName) parts.push(`package=${packageName}`);
    if (title) parts.push(`S.title=${encodeURIComponent(title)}`);
    if (fallbackURL) parts.push(`S.browser_fallback_url=${encodeURIComponent(fallbackURL)}`);
    parts.push("end");
    return parts.join(";");
  };

  const playStoreUrl = (packageName) =>
    `https://play.google.com/store/apps/details?id=${encodeURIComponent(packageName)}`;

  const ANDROID_PACKAGES = {
    "android-vlc": "org.videolan.vlc",
    "android-vlc-beta": "org.videolan.vlc.debug",
    "android-mx": "com.mxtech.videoplayer.ad",
    "android-mx-pro": "com.mxtech.videoplayer.pro",
    "android-splayer": "com.young.simple.player",
    "android-next": "dev.anilbeesetti.nextplayer",
    "android-nova": "org.courville.nova",
    "android-mpv": "is.xyz.mpv",
    "android-just": "com.brouken.player",
    "android-nplayer": "com.newin.nplayer.pro",
  };

  /** Resolves a `data-player` key to the deep link that opens it, or "". */
  const buildPlayerHref = (playerKey) => {
    if (!streamUrl) return "";
    const absolute = absoluteStreamUrl();
    const encoded = encodeURIComponent(absolute);

    if (playerKey === "android-chooser") return buildAndroidIntent({ packageName: "", title: fileName });

    const androidPackage = ANDROID_PACKAGES[playerKey];
    if (androidPackage) {
      return buildAndroidIntent({
        packageName: androidPackage,
        fallbackURL: playStoreUrl(androidPackage),
      });
    }

    const iosHrefs = {
      "ios-vlc": `vlc-x-callback://x-callback-url/stream?url=${encoded}`,
      "ios-infuse": `infuse://x-callback-url/play?url=${encoded}`,
      "ios-nplayer": `nplayer://weblink?url=${encoded}`,
      "ios-outplayer": `outplayer://x-callback-url/play?url=${encoded}`,
      "ios-oplayer": `oplayer://x-callback-url/play?url=${encoded}`,
    };
    if (iosHrefs[playerKey]) return iosHrefs[playerKey];

    const noFragment = absolute.replace(/#/g, "%23");
    const desktopHrefs = {
      "desktop-vlc": `vlc://${noFragment}`,
      "desktop-potplayer": `potplayer://${noFragment}`,
      "desktop-iina": `iina://weblink?url=${encoded}`,
      "desktop-mpv": `mpv://${noFragment}`,
      "desktop-kmplayer": `kmplayer://${noFragment}`,
    };
    return desktopHrefs[playerKey] || "";
  };

  const wirePlayerLinks = () => {
    document.querySelectorAll(".player-link[data-player]").forEach((link) => {
      const href = buildPlayerHref(link.dataset.player);
      if (!href) {
        link.setAttribute("aria-disabled", "true");
        link.setAttribute("tabindex", "-1");
        link.removeAttribute("href");
        return;
      }
      link.href = href;
    });

    drawerPanel?.addEventListener("click", (event) => {
      const link = event.target.closest(".player-link[data-player]");
      if (!link || link.getAttribute("aria-disabled") === "true") return;
      // Intents carry their own fallback; desktop schemes cannot be detected.
      if (link.href.startsWith("intent://")) return;
      let leftPage = false;
      const onVisibilityChange = () => {
        if (document.hidden) leftPage = true;
      };
      document.addEventListener("visibilitychange", onVisibilityChange, { once: true });
      setTimeout(() => {
        document.removeEventListener("visibilitychange", onVisibilityChange);
        if (!leftPage) {
          showToast("If the player did not open, copy the link and paste it in the app.");
        }
      }, 1100);
    });
  };

  // ── Drawer toggle ────────────────────────────────────────────────────────
  /**
   * max-height + overflow hide the panel visually but leave its links tabbable;
   * `inert` removes them from keyboard order. The forced reflow lets the first
   * max-height transition run after `inert` clears.
   */
  const setDrawerOpen = (open) => {
    if (!drawerPanel) return;
    if (open) {
      drawerPanel.removeAttribute("inert");
      void drawerPanel.offsetHeight; // flush the inert removal
      drawerPanel.classList.add("open");
    } else {
      drawerPanel.classList.remove("open");
      drawerPanel.setAttribute("inert", "");
    }
    playersToggle?.setAttribute("aria-expanded", String(open));
  };

  document.getElementById("openExternalPlayer")?.addEventListener("click", () => {
    if (playersToggle?.getAttribute("aria-expanded") !== "true") playersToggle?.click();
    playersToggle?.focus();
  });

  playersToggle?.addEventListener("click", () => {
    const expanded = playersToggle.getAttribute("aria-expanded") === "true";
    setDrawerOpen(!expanded);
    if (!expanded) {
      setTimeout(() => {
        drawerPanel?.scrollIntoView({
          behavior: prefersReducedMotion() ? "auto" : "smooth",
          block: "nearest",
        });
      }, 100);
    }
  });

  // ── Copy link ────────────────────────────────────────────────────────────
  let copyResetTimer = null;

  const confirmCopy = () => {
    if (!copyBtn) return;
    clearTimeout(copyResetTimer);
    const label = copyBtn.querySelector("span");
    const originalText = label ? label.textContent : "";
    copyBtn.classList.add("is-confirmed");
    if (label) label.textContent = "Copied";
    copyBtn.setAttribute("aria-label", "Link copied to clipboard");
    copyResetTimer = setTimeout(() => {
      copyBtn.classList.remove("is-confirmed");
      if (label) label.textContent = originalText || "Copy Link";
      copyBtn.setAttribute("aria-label", "Copy Link");
    }, TOAST_VISIBLE_MS);
  };

  copyBtn?.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(absoluteStreamUrl());
      confirmCopy();
    } catch {
      console.warn('Clipboard API unavailable, falling back to execCommand("copy")');
      const scratch = document.createElement("textarea");
      scratch.value = absoluteStreamUrl();
      scratch.style.cssText = "position:fixed;left:-9999px";
      document.body.appendChild(scratch);
      scratch.select();
      try {
        // Returns false without throwing when the browser refuses the copy.
        if (!document.execCommand("copy")) throw new Error("copy rejected");
        confirmCopy();
      } catch {
        showToast("Failed to copy — try selecting the link manually", "error");
      }
      scratch.remove();
    }
  });

  // ── Download feedback ────────────────────────────────────────────────────
  let downloadResetTimer = null;

  downloadBtn?.addEventListener("click", () => {
    clearTimeout(downloadResetTimer);
    const label = downloadBtn.querySelector("span");
    const originalText = label ? label.textContent : "";
    downloadBtn.classList.add("is-confirmed");
    if (label) label.textContent = "Starting…";
    downloadResetTimer = setTimeout(() => {
      downloadBtn.classList.remove("is-confirmed");
      if (label) label.textContent = originalText || "Download";
    }, 1500);
  });

  // ── Footer year ──────────────────────────────────────────────────────────
  const setCopyrightYear = () => {
    const slot = document.getElementById("copyrightYear");
    if (slot) slot.textContent = new Date().getFullYear();
  };

  initTheme();
  prunePlayerGroups();
  wirePlayerLinks();
  setCopyrightYear();
})();
