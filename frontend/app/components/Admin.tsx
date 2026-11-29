"use client";
// Espace administrateur central : indicateurs, réservations et réconciliation.
import { useCallback, useEffect, useState } from "react";
import { api, Reservation } from "@/lib/api";

type Stats = {
  reservations_by_status: Record<string, number>;
  active_loans_by_university: Record<string, number>;
};
type ReportLine = { reservation_id: string; outcome: string; detail: string };

export default function Admin() {
  const [stats, setStats] = useState<Stats | null>(null);
  const [reservations, setReservations] = useState<Reservation[]>([]);
  const [report, setReport] = useState<ReportLine[] | null>(null);

  const refresh = useCallback(async () => {
    setStats(await api<Stats>("/admin/stats"));
    setReservations(await api<Reservation[]>("/admin/reservations"));
  }, []);

  useEffect(() => {
    refresh();
    const timer = setInterval(refresh, 3000);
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
      {stats && (
        <div className="cards">
          {Object.entries(stats.reservations_by_status).map(([status, n]) => (
            <div key={status} className="card"><b>{n}</b><span>{status}</span></div>
          ))}
          {Object.entries(stats.active_loans_by_university).map(([u, n]) => (
            <div key={u} className="card"><b>{n}</b><span>prêts actifs {u}</span></div>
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
      <h3>Dernières réservations</h3>
      <table>
        <thead>
          <tr><th>Date</th><th>Étudiant</th><th>Université</th><th>Statut</th></tr>
        </thead>
        <tbody>
          {reservations.map((r) => (
            <tr key={r.id}>
              <td>{new Date(r.created_at).toLocaleString("fr-FR")}</td>
              <td>{r.global_student_id.slice(0, 8)}…</td>
              <td>{r.university_code}</td>
              <td><span className={`status ${r.status}`}>{r.status}</span></td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}