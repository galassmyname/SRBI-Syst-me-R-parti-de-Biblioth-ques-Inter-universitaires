"use client";
// Espace administrateur central : état du réseau (étape 12), réservations et réconciliation.
import { useCallback, useEffect, useState } from "react";
import { api, Reservation } from "@/lib/api";

type Stats = {
  reservations_by_status: Record<string, number>;
  active_loans_by_university: Record<string, number>;
};
type ReportLine = { reservation_id: string; outcome: string; detail: string };
type Service = { name: string; up: boolean; latency_ms?: number; books?: number; copies?: number; active_loans?: number };
type Queue = { name: string; ready: number; unacked: number; consumers: number };
type Group = { group: string; topics: string[]; lag: number };
type Outbox = { pending: number; oldest_pending: string | null };
type Network = {
  services: Service[];
  totals: { universities_up: number; universities_total: number; books: number; copies: number; active_loans: number };
  rabbitmq: { up: boolean; queues?: Queue[] };
  kafka: { up: boolean; topics?: string[]; groups?: Group[] };
  outbox: Record<string, Outbox>;
  attention: { pending_too_long: number; requires_reconciliation: number };
};
type Reconciliation = { reservation_id: string; outcome: string; detail: string; reconciled_at: string };

function Dot({ ok }: { ok: boolean }) {
  return <span className={`dot ${ok ? "ok" : "ko"}`} />;
}

export default function Admin() {
  const [stats, setStats] = useState<Stats | null>(null);
  const [network, setNetwork] = useState<Network | null>(null);
  const [reservations, setReservations] = useState<Reservation[]>([]);
  const [history, setHistory] = useState<Reconciliation[]>([]);
  const [report, setReport] = useState<ReportLine[] | null>(null);

  const refresh = useCallback(async () => {
    const [s, n, r, h] = await Promise.all([
      api<Stats>("/admin/stats"),
      api<Network>("/admin/network"),
      api<Reservation[]>("/admin/reservations"),
      api<Reconciliation[]>("/admin/reconciliations"),
    ]);
    setStats(s);
    setNetwork(n);
    setReservations(r);
    setHistory(h);
  }, []);

  useEffect(() => {
    refresh();
    const timer = setInterval(refresh, 5000);
    return () => clearInterval(timer);
  }, [refresh]);

  async function reconcile() {
    const data = await api<{ report: ReportLine[] }>("/admin/reconcile", { method: "POST" });
    setReport(data.report);
    refresh();
  }

  return (
    <section>
      <h2>Administration du réseau</h2>

      {network && (
        <>
          <h3>Indicateurs du réseau</h3>
          <div className="cards">
            <div className="card"><b>{network.totals.universities_up}/{network.totals.universities_total}</b><span>universités opérationnelles</span></div>
            <div className="card"><b>{network.totals.books}</b><span>ouvrages</span></div>
            <div className="card"><b>{network.totals.copies}</b><span>exemplaires</span></div>
            <div className="card"><b>{network.totals.active_loans}</b><span>prêts actifs</span></div>
            <div className={`card ${network.attention.requires_reconciliation + network.attention.pending_too_long > 0 ? "alert" : ""}`}>
              <b>{network.attention.requires_reconciliation + network.attention.pending_too_long}</b>
              <span>opérations à réconcilier</span>
            </div>
          </div>

          <h3>État des services</h3>
          <div className="cards">
            {network.services.map((s) => (
              <div key={s.name} className="card">
                <span><Dot ok={s.up} /> <strong>{s.name}</strong></span>
                <span>{s.up ? (s.latency_ms !== undefined ? `${s.latency_ms} ms` : "en ligne") : "INJOIGNABLE"}</span>
              </div>
            ))}
            <div className="card"><span><Dot ok={network.rabbitmq.up} /> <strong>RabbitMQ</strong></span><span>{network.rabbitmq.up ? "en ligne" : "INJOIGNABLE"}</span></div>
            <div className="card"><span><Dot ok={network.kafka.up} /> <strong>Kafka</strong></span><span>{network.kafka.up ? "en ligne" : "INJOIGNABLE"}</span></div>
          </div>

          <div className="two-cols">
            <div>
              <h3>RabbitMQ : files de commandes</h3>
              <table>
                <thead><tr><th>File</th><th>En attente</th><th>En cours</th><th>Consommateurs</th></tr></thead>
                <tbody>
                  {network.rabbitmq.queues?.map((q) => (
                    <tr key={q.name} className={q.name === "srbi.dlq" && q.ready > 0 ? "alert-row" : ""}>
                      <td><code>{q.name}</code></td><td>{q.ready}</td><td>{q.unacked}</td>
                      <td>{q.consumers === 0 && q.name !== "srbi.dlq" ? <span className="ko-text">0</span> : q.consumers}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div>
              <h3>Kafka : retard des consommateurs</h3>
              <table>
                <thead><tr><th>Groupe</th><th>Topic</th><th>Retard</th></tr></thead>
                <tbody>
                  {network.kafka.groups?.map((g) => (
                    <tr key={g.group} className={g.lag > 0 ? "warn-row" : ""}>
                      <td><code>{g.group}</code></td><td>{g.topics.join(", ")}</td><td>{g.lag}</td>
                    </tr>
                  ))}
                  {network.kafka.groups?.length === 0 && <tr><td colSpan={3}>Aucun groupe actif.</td></tr>}
                </tbody>
              </table>
            </div>
          </div>

          <h3>Outbox : messages écrits, pas encore publiés</h3>
          <div className="cards">
            {Object.entries(network.outbox).map(([name, o]) => (
              <div key={name} className={`card ${o.pending > 0 ? "alert" : ""}`}><b>{o.pending}</b><span>{name}</span></div>
            ))}
          </div>
        </>
      )}

      <h3>Réservations</h3>
      {stats && (
        <div className="cards">
          {Object.entries(stats.reservations_by_status).map(([status, n]) => (
            <div key={status} className="card"><b>{n}</b><span>{status}</span></div>
          ))}
        </div>
      )}
      <div className="row">
        <button onClick={reconcile}>Lancer la réconciliation</button>
      </div>
      {report && (
        <p className="message">
          {report.length === 0
            ? "Aucune réservation douteuse."
            : report.map((l) => `${l.reservation_id.slice(0, 8)} : ${l.outcome} (${l.detail})`).join(" · ")}
        </p>
      )}
      <table>
        <thead>
          <tr><th>Date</th><th>Étudiant</th><th>Université</th><th>Statut</th><th>Saga</th></tr>
        </thead>
        <tbody>
          {reservations.slice(0, 15).map((r) => (
            <tr key={r.id}>
              <td>{new Date(r.created_at).toLocaleString("fr-FR")}</td>
              <td>{r.global_student_id.slice(0, 8)}…</td>
              <td>{r.university_code}</td>
              <td><span className={`status ${r.status}`}>{r.status}</span></td>
              <td><code>{r.saga_state}</code></td>
            </tr>
          ))}
        </tbody>
      </table>

      <h3>Historique des réconciliations</h3>
      <table>
        <thead><tr><th>Date</th><th>Réservation</th><th>Décision</th><th>Détail</th></tr></thead>
        <tbody>
          {history.map((h, i) => (
            <tr key={i}>
              <td>{new Date(h.reconciled_at).toLocaleString("fr-FR")}</td>
              <td>{h.reservation_id.slice(0, 8)}…</td>
              <td><span className="status">{h.outcome}</span></td>
              <td>{h.detail}</td>
            </tr>
          ))}
          {history.length === 0 && <tr><td colSpan={4}>Aucune réconciliation pour l&apos;instant.</td></tr>}
        </tbody>
      </table>
    </section>
  );
}
