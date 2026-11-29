"use client";
// Espace bibliothécaire : emprunts en cours dans SA bibliothèque, et retours.
import { useCallback, useEffect, useState } from "react";
import { api, Reservation } from "@/lib/api";

export default function Librarian({ university }: { university?: string }) {
  const [loans, setLoans] = useState<Reservation[]>([]);
  const [message, setMessage] = useState("");

  const refresh = useCallback(async () => {
    setLoans(await api<Reservation[]>("/librarian/loans"));
  }, []);

  useEffect(() => {
    refresh();
    const timer = setInterval(refresh, 2000);
    return () => clearInterval(timer);
  }, [refresh]);

  async function registerReturn(id: string) {
    try {
      await api(`/librarian/returns/${id}`, { method: "POST" });
      setMessage("Retour envoyé à la bibliothèque, confirmation en cours…");
    } catch (e) {
      setMessage((e as Error).message);
    }
  }

  return (
    <section>
      <h2>Espace bibliothécaire ({university})</h2>
      {message && <p className="message">{message}</p>}
      <table>
        <thead>
          <tr><th>Date</th><th>Étudiant (pseudonyme)</th><th>Exemplaire</th><th></th></tr>
        </thead>
        <tbody>
          {loans.map((r) => (
            <tr key={r.id}>
              <td>{new Date(r.created_at).toLocaleString("fr-FR")}</td>
              <td>{r.global_student_id.slice(0, 8)}…</td>
              <td>{r.copy_id.slice(0, 8)}…</td>
              <td><button onClick={() => registerReturn(r.id)}>Enregistrer le retour</button></td>
            </tr>
          ))}
          {loans.length === 0 && <tr><td colSpan={4}>Aucun emprunt en cours.</td></tr>}
        </tbody>
      </table>
    </section>
  );
}