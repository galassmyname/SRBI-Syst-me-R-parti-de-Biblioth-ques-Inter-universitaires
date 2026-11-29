"use client";
// Espace étudiant : recherche fédérée, emprunt, quota et emprunts.
import { useCallback, useEffect, useState } from "react";
import { api, Book, Reservation } from "@/lib/api";
 
type Quota = { active_loans: number; max: number; remaining: number };
 
export default function Student() {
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
 
  return (
    <section>
      <h2>Espace étudiant</h2>
      {quota && (
        <p className="quota">
          Quota : <b>{quota.active_loans} / {quota.max}</b> emprunts actifs, {quota.remaining} place(s) restante(s)
        </p>
      )}
      {message && <p className="message">{message}</p>}
 
      <h3>Catalogue fédéré</h3>
      <div className="row">
        <input value={query} onChange={(e) => setQuery(e.target.value)} placeholder="Titre ou auteur" />
        <button onClick={search}>Rechercher</button>
      </div>
      {unavailable.length > 0 && <p className="warn">Indisponible : {unavailable.join(", ")}</p>}
      <table>
        <thead>
          <tr><th>Titre</th><th>Auteur</th><th>Université</th><th>Exemplaires</th></tr>
        </thead>
        <tbody>
          {books.map((book) => {
            const free = book.copies.filter((c) => c.status === "AVAILABLE");
            return (
              <tr key={book.id}>
                <td>{book.title}</td>
                <td>{book.author}</td>
                <td>{book.university_code}</td>
                <td>
                  {free.length} disponible(s){" "}
                  {free.length > 0 && <button onClick={() => borrow(book, free[0].id)}>Emprunter</button>}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
 
      <h3>Mes emprunts</h3>
      <table>
        <thead>
          <tr><th>Date</th><th>À rendre à</th><th>Statut</th><th>Détail</th></tr>
        </thead>
        <tbody>
          {loans.map((r) => (
            <tr key={r.id}>
              <td>{new Date(r.created_at).toLocaleString("fr-FR")}</td>
              <td>{r.university_code}</td>
              <td><span className={`status ${r.status}`}>{r.status}</span></td>
              <td>{r.reason ?? ""}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
 