"use client";
// Espace étudiant : profil, quota, emprunts en cours, historique (étape 15),
// et recherche fédérée avec emprunt.
import { useCallback, useEffect, useState } from "react";
import { api, Book, formatDate, Reservation, UNIVERSITY_NAMES } from "@/lib/api";
import { useUser } from "./AuthProvider";
 
type Quota = { active_loans: number; max: number; remaining: number };
 
const IN_PROGRESS = ["PENDING", "UNKNOWN", "COMMITTED"];
const STATUS_LABEL: Record<string, string> = {
  PENDING: "En cours de traitement",
  UNKNOWN: "En vérification",
  COMMITTED: "Emprunté",
  RETURNED: "Rendu",
  ABORTED: "Refusé",
};
 
export default function Student() {
  const user = useUser()!;
  const [query, setQuery] = useState("");
  const [books, setBooks] = useState<Book[]>([]);
  const [unavailable, setUnavailable] = useState<string[]>([]);
  const [loans, setLoans] = useState<Reservation[]>([]);
  const [quota, setQuota] = useState<Quota | null>(null);
  const [message, setMessage] = useState("");
 
  const refresh = useCallback(async () => {
    setLoans(await api<Reservation[]>("/me/loans"));
    setQuota(await api<Quota>("/me/quota"));
  }, []);
 
  const search = useCallback(async () => {
    const data = await api<{ results: Book[]; unavailable: string[] }>(
      `/catalog${query ? `?q=${encodeURIComponent(query)}` : ""}`
    );
    setBooks(data.results);
    setUnavailable(data.unavailable);
  }, [query]);
 
  useEffect(() => {
    search();
    refresh();
    // La confirmation arrive en asynchrone (RabbitMQ) : on rafraîchit toutes les 2 s.
    const timer = setInterval(refresh, 2000);
    return () => clearInterval(timer);
  }, []); // eslint-disable-line react-hooks/exhaustive-deps
 
  async function borrow(book: Book, copyId: string) {
    setMessage("");
    try {
      await api("/loans", {
        method: "POST",
        body: JSON.stringify({ university_code: book.university_code, copy_id: copyId }),
      });
      setMessage(`Demande envoyée pour « ${book.title} » (${book.university_code}).`);
      refresh();
      setTimeout(search, 2500);
    } catch (e) {
      setMessage((e as Error).message);
    }
  }
 
  const current = loans.filter((r) => IN_PROGRESS.includes(r.status));
  const history = loans.filter((r) => !IN_PROGRESS.includes(r.status));
  const today = new Date();
 
  return (
    <section>
      <h2>Espace étudiant</h2>
 
      <div className="cards">
        <div className="card">
          <span>Connecté en tant que</span>
          <strong>{user.username}</strong>
          <span>{user.university ? `${user.university} · ${UNIVERSITY_NAMES[user.university] ?? ""}` : "Rattachement inconnu"}</span>
        </div>
        {quota && (
          <>
            <div className={`card ${quota.remaining === 0 ? "alert" : ""}`}>
              <b>{quota.active_loans} / {quota.max}</b><span>emprunts actifs (réseau)</span>
            </div>
            <div className="card"><b>{quota.remaining}</b><span>place(s) restante(s)</span></div>
          </>
        )}
      </div>
      {message && <p className="message">{message}</p>}
 
      <h3>Mes emprunts en cours</h3>
      <table>
        <thead>
          <tr><th>Ouvrage</th><th>À rendre avant le</th><th>À rendre à</th><th>Statut</th></tr>
        </thead>
        <tbody>
          {current.map((r) => {
            const late = r.due_date && new Date(r.due_date) < today;
            return (
              <tr key={r.id} className={late ? "alert-row" : ""}>
                <td>{r.book_title ?? "…"}{r.copy_code && <><br /><small><code>{r.copy_code}</code></small></>}</td>
                <td>{formatDate(r.due_date)}{late && " (en retard)"}</td>
                <td><b>{r.university_code}</b><br /><small>{UNIVERSITY_NAMES[r.university_code]}</small></td>
                <td><span className={`status ${r.status}`}>{STATUS_LABEL[r.status] ?? r.status}</span></td>
              </tr>
            );
          })}
          {current.length === 0 && <tr><td colSpan={4}>Aucun emprunt en cours.</td></tr>}
        </tbody>
      </table>
 
      <h3>Catalogue fédéré</h3>
      <div className="row">
        <input value={query} onChange={(e) => setQuery(e.target.value)} placeholder="Titre, auteur ou ISBN" />
        <button onClick={search}>Rechercher</button>
      </div>
      {unavailable.length > 0 && <p className="warn">Temporairement indisponible : {unavailable.join(", ")}</p>}
      <table>
        <thead>
          <tr><th>Titre</th><th>Auteur</th><th>Université</th><th>Exemplaires</th></tr>
        </thead>
        <tbody>
          {books.map((book) => {
            const free = book.copies.filter((c) => c.status === "AVAILABLE");
            return (
              <tr key={`${book.university_code}-${book.id}`}>
                <td>{book.title}</td>
                <td>{book.author}</td>
                <td>{book.university_code}</td>
                <td>
                  {free.length}/{book.copies.length} disponible(s){" "}
                  {free.length > 0 && <button onClick={() => borrow(book, free[0].id)}>Emprunter</button>}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
 
      <h3>Historique</h3>
      <table>
        <thead>
          <tr><th>Date de la demande</th><th>Ouvrage</th><th>Université</th><th>Résultat</th><th>Détail</th></tr>
        </thead>
        <tbody>
          {history.map((r) => (
            <tr key={r.id}>
              <td>{new Date(r.created_at).toLocaleString("fr-FR")}</td>
              <td>{r.book_title ?? "—"}</td>
              <td>{r.university_code}</td>
              <td><span className={`status ${r.status}`}>{STATUS_LABEL[r.status] ?? r.status}</span></td>
              <td>{r.reason ?? ""}</td>
            </tr>
          ))}
          {history.length === 0 && <tr><td colSpan={5}>Pas encore d&apos;historique.</td></tr>}
        </tbody>
      </table>
    </section>
  );
}
 