import { FormEvent, useCallback, useEffect, useState } from "react";

type Photo = {
  id: string;
  file_name: string;
  file_path: string;
  availability: "available" | "missing";
  processing_status: string;
  captured_at: string | null;
  camera_make: string | null;
  camera_model: string | null;
  lens_model: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
};

type Scan = {
  id: string;
  status: string;
  jobs_total: number;
  jobs_finished: number;
  error: string | null;
};

type WorkerState = {
  paused: boolean;
  pending_jobs: number;
};

type LibraryState = {
  root: string;
  status: string;
  last_scan_at: string | null;
};

async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(`/api${path}`, {
    ...options,
    headers: { "Content-Type": "application/json", ...options?.headers },
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.detail ?? `Request failed (${response.status})`);
  }
  return response.json() as Promise<T>;
}

function App() {
  const [photos, setPhotos] = useState<Photo[]>([]);
  const [photosLoaded, setPhotosLoaded] = useState(false);
  const [scans, setScans] = useState<Scan[]>([]);
  const [workers, setWorkers] = useState<WorkerState>({ paused: false, pending_jobs: 0 });
  const [library, setLibrary] = useState<LibraryState | null>(null);
  const [selectedPhoto, setSelectedPhoto] = useState<Photo | null>(null);
  const [query, setQuery] = useState("");
  const [camera, setCamera] = useState("");
  const [dateFrom, setDateFrom] = useState("");
  const [dateTo, setDateTo] = useState("");
  const [includeMissing, setIncludeMissing] = useState(false);
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);

  const refresh = useCallback(async (loadPhotos = true) => {
    try {
      const [photoResult, scanResult, workerResult, libraryResult] = await Promise.all([
        loadPhotos || !photosLoaded
          ? api<Photo[]>(`/photos?include_missing=${includeMissing}`)
          : Promise.resolve(null),
        api<Scan[]>("/scans"),
        api<WorkerState>("/workers"),
        api<LibraryState>("/library"),
      ]);
      if (photoResult !== null) {
        setPhotos(photoResult);
        setPhotosLoaded(true);
      }
      setScans(scanResult);
      setWorkers(workerResult);
      setLibrary(libraryResult);
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load the catalog.");
    }
  }, [includeMissing, photosLoaded]);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(false), 5000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  async function search(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const params = new URLSearchParams({ include_missing: String(includeMissing) });
    if (query) params.set("q", query);
    if (camera) params.set("camera", camera);
    if (dateFrom) params.set("date_from", dateFrom);
    if (dateTo) params.set("date_to", dateTo);
    setBusy(true);
    try {
      setPhotos(await api<Photo[]>(`/photos?${params.toString()}`));
      setPhotosLoaded(true);
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Search failed.");
    } finally {
      setBusy(false);
    }
  }

  async function startScan() {
    setBusy(true);
    try {
      await api<Scan>("/scans", { method: "POST" });
      await refresh(false);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not start a scan.");
    } finally {
      setBusy(false);
    }
  }

  async function toggleWorkers() {
    setBusy(true);
    try {
      setWorkers(
        await api<WorkerState>(workers.paused ? "/workers/resume" : "/workers/pause", {
          method: "POST",
        }),
      );
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not update worker state.");
    } finally {
      setBusy(false);
    }
  }

  async function confirmEmptyScan() {
    const scan = scans[0];
    if (!scan) return;
    setBusy(true);
    try {
      await api<Scan>(`/scans/${scan.id}/confirm-empty`, { method: "POST" });
      await refresh();
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not confirm the empty scan.");
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="shell">
      <header className="topbar">
        <a className="brand" href="/" aria-label="Photo Master home">
          <span className="brand-mark">P</span>
          <span>Photo Master</span>
        </a>
        <div className="top-actions">
          <span className={`worker-indicator ${workers.paused ? "paused" : ""}`}>
            <span className="status-dot" />
            {workers.paused ? "Workers paused" : "Processing enabled"}
          </span>
          <button className="button quiet" onClick={toggleWorkers} disabled={busy}>
            {workers.paused ? "Resume workers" : "Pause workers"}
          </button>
          <button className="button primary" onClick={startScan} disabled={busy}>
            <span aria-hidden="true">＋</span> Scan library
          </button>
        </div>
      </header>

      <section className="intro">
        <div>
          <p className="eyebrow">YOUR PERSONAL PHOTO LIBRARY</p>
          <h1>Every photo, in view.</h1>
          <p className="subtitle">Browse previews and find the moment you remember.</p>
        </div>
        <div className="library-stat">
          <strong>{photos.length}</strong>
          <span>photos shown</span>
        </div>
      </section>

      {notice && <div className="notice" role="alert">{notice}</div>}

      <section className="workspace">
        <aside className="sidebar">
          <form onSubmit={search}>
            <label className="field-label" htmlFor="search">Search library</label>
            <div className="search-input">
              <span aria-hidden="true">⌕</span>
              <input
                id="search"
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="Name, camera, lens…"
              />
            </div>

            <label className="field-label" htmlFor="camera">Camera</label>
            <input
              id="camera"
              className="text-input"
              value={camera}
              onChange={(event) => setCamera(event.target.value)}
              placeholder="Camera make or model"
            />

            <div className="date-row">
              <div>
                <label className="field-label" htmlFor="date-from">From</label>
                <input
                  id="date-from"
                  className="text-input"
                  type="date"
                  value={dateFrom}
                  onChange={(event) => setDateFrom(event.target.value)}
                />
              </div>
              <div>
                <label className="field-label" htmlFor="date-to">To</label>
                <input
                  id="date-to"
                  className="text-input"
                  type="date"
                  value={dateTo}
                  onChange={(event) => setDateTo(event.target.value)}
                />
              </div>
            </div>

            <label className="check-row">
              <input
                type="checkbox"
                checked={includeMissing}
                onChange={(event) => setIncludeMissing(event.target.checked)}
              />
              <span>Include unavailable originals</span>
            </label>
            <button className="button filter-button" type="submit" disabled={busy}>
              Apply filters
            </button>
          </form>

          <div className="queue-card">
            <div className="queue-heading">
              <span className="queue-icon" aria-hidden="true">↻</span>
              <strong>Processing queue</strong>
            </div>
            <p>
              {workers.pending_jobs} {workers.pending_jobs === 1 ? "photo" : "photos"} waiting
            </p>
            <button className="text-button" onClick={toggleWorkers} disabled={busy}>
              {workers.paused ? "Resume processing →" : "Pause after current photo →"}
            </button>
          </div>
        </aside>

        <section className="catalog">
          <div className="catalog-header">
            <div>
              <h2>Library</h2>
              <p>Previews stay available when an original is offline.</p>
            </div>
            <div className="scan-state">
              <span>
                {scans[0]
                  ? `Scan ${scans[0].status.replaceAll("_", " ")} · ${scans[0].jobs_finished}/${scans[0].jobs_total}`
                  : "No scans yet"}
              </span>
              <span>{library ? `Source ${library.status.replaceAll("_", " ")}` : "Checking source…"}</span>
            </div>
          </div>

          {scans[0]?.status === "confirm_empty" ? (
            <div className="scan-warning" role="status">
              <p>{scans[0].error}</p>
              <button className="button quiet" onClick={confirmEmptyScan} disabled={busy}>
                Confirm empty folder
              </button>
            </div>
          ) : scans[0]?.error ? (
            <p className="scan-error">{scans[0].error}</p>
          ) : null}

          {photos.length === 0 ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">▧</div>
              <h3>Your catalog is ready for its first scan</h3>
              <p>Mount a photo folder, then scan to build your searchable collection.</p>
              <button className="button primary" onClick={startScan} disabled={busy}>
                Scan library
              </button>
            </div>
          ) : (
            <div className="photo-grid">
              {photos.map((photo) => (
                <article className="photo-card" key={photo.id}>
                  <button
                    className="photo-frame preview-button"
                    type="button"
                    onClick={() => setSelectedPhoto(photo)}
                    aria-label={`Preview ${photo.file_name}`}
                  >
                    <img src={`/api/photos/${photo.id}/thumbnail`} alt="" loading="lazy" />
                    {photo.availability === "missing" && (
                      <span className="missing-badge">Original unavailable</span>
                    )}
                    {photo.processing_status !== "complete" && (
                      <span className="processing-badge">{photo.processing_status}</span>
                    )}
                  </button>
                  <div className="photo-info">
                    <strong title={photo.file_name}>{photo.file_name}</strong>
                    <span>
                      {photo.captured_at
                        ? new Date(photo.captured_at).toLocaleDateString()
                        : photo.camera_model ?? photo.availability}
                    </span>
                  </div>
                </article>
              ))}
            </div>
          )}
        </section>
      </section>
      {selectedPhoto && (
        <div className="lightbox" role="presentation" onClick={() => setSelectedPhoto(null)}>
          <section
            className="lightbox-content"
            role="dialog"
            aria-modal="true"
            aria-label={`Preview ${selectedPhoto.file_name}`}
            onClick={(event) => event.stopPropagation()}
          >
            <button
              className="lightbox-close"
              type="button"
              onClick={() => setSelectedPhoto(null)}
              aria-label="Close preview"
            >
              ×
            </button>
            <img src={`/api/photos/${selectedPhoto.id}/thumbnail`} alt={selectedPhoto.file_name} />
            <div className="lightbox-info">
              <h2>{selectedPhoto.file_name}</h2>
              <p>{selectedPhoto.file_path}</p>
              <div className="detail-row">
                <span>{selectedPhoto.captured_at ? new Date(selectedPhoto.captured_at).toLocaleString() : "Date unknown"}</span>
                <span>{[selectedPhoto.camera_make, selectedPhoto.camera_model].filter(Boolean).join(" ") || "Camera unknown"}</span>
                <span>{selectedPhoto.lens_model || "Lens unknown"}</span>
                <span>{selectedPhoto.width && selectedPhoto.height ? `${selectedPhoto.width} × ${selectedPhoto.height}` : "Dimensions unknown"}</span>
                <span>
                  {selectedPhoto.latitude !== null && selectedPhoto.longitude !== null
                    ? `${selectedPhoto.latitude.toFixed(5)}, ${selectedPhoto.longitude.toFixed(5)}`
                    : "Location unknown"}
                </span>
              </div>
              {selectedPhoto.availability === "missing" && (
                <p className="missing-detail">The original is unavailable; this cached preview remains in the catalog.</p>
              )}
            </div>
          </section>
        </div>
      )}
    </main>
  );
}

export default App;
