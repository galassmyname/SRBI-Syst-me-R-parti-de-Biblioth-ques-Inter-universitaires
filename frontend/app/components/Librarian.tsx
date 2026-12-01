"use client";
// Espace bibliothécaire : catalogue de SA bibliothèque (étape 10), auteurs du référentiel
// central (étape 11), emprunts en cours et retours.
import { FormEvent, useCallback, useEffect, useState } from "react";
import { api, Author, Book, formatDate, Reservation } from "@/lib/api";
 
const EMPTY = { isbn: "", title: "", author_id: "", description: "" };
const EMPTY_AUTHOR = { full_name: "", nationality: "" };
 
type Stats = {
  books: number; copies: number; copies_by_status: Record<string, number>;
  active_loans: number; overdue_loans: number; returns_total: number; requests_in_progress: number;
};
type Activity = { id: string; status: string; book_title: string | null; copy_code: string | null;
                  reason: string | null; updated_at: string };
const STATUS_LABEL: Record<string, string> = {
  AVAILABLE: "Disponible",
  BORROWED: "Emprunté",
  MAINTENANCE: "En réparation",
  LOST: "Perdu",
};
 
export default function Librarian({ university }: { university?: string }) {
  const [loans, setLoans] = useState<Reservation[]>([]);
  const [stats, setStats] = useState<Stats | null>(null);
  const [activity, setActivity] = useState<Activity[]>([]);
  const [books, setBooks] = useState<Book[]>([]);
  const [authors, setAuthors] = useState<Author[]>([]);
  const [newAuthor, setNewAuthor] = useState(EMPTY_AUTHOR);
  const [form, setForm] = useState(EMPTY);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [newCopy, setNewCopy] = useState<Record<string, string>>({});
  const [message, setMessage] = useState("");
 
  // Étape 15 : emprunts, indicateurs et activité sont rafraîchis ensemble.
  const refreshLoans = useCallback(async () => {
    const [l, s, a] = await Promise.all([
      api<Reservation[]>("/librarian/loans"),
      api<Stats>("/librarian/stats"),
      api<Activity[]>("/librarian/activity"),
    ]);
    setLoans(l);
    setStats(s);
    setActivity(a);
  }, []);
 
  const refreshBooks = useCallback(async () => {
    setBooks(await api<Book[]>("/librarian/books"));
  }, []);
 
  const refreshAuthors = useCallback(async () => {
    setAuthors(await api<Author[]>("/referentiel/authors"));
  }, []);
 
  useEffect(() => {
    refreshAuthors();
    refreshBooks().catch((e) => setMessage((e as Error).message));
    refreshLoans();
    const timer = setInterval(refreshLoans, 2000);
    return () => clearInterval(timer);
  }, [refreshAuthors, refreshBooks, refreshLoans]);
 
  // Petite fonction commune : appelle l'API, affiche le résultat, recharge le catalogue.
  async function run(action: () => Promise<unknown>, success: string) {
    try {
      await action();
      setMessage(success);
      await refreshBooks();
    } catch (e) {
      setMessage((e as Error).message);
    }
  }
 
  async function saveBook(e: FormEvent) {
    e.preventDefault();
    if (editingId) {
      await run(
        () => api(`/librarian/books/${editingId}`, { method: "PUT", body: JSON.stringify(form) }),
        `Ouvrage « ${form.title} » modifié.`
      );
    } else {
      await run(
        () => api("/librarian/books", { method: "POST", body: JSON.stringify(form) }),
        `Ouvrage « ${form.title} » ajouté.`
      );
    }
    setForm(EMPTY);
    setEditingId(null);
  }
 
  function startEdit(book: Book) {
    setEditingId(book.id);
    setForm({ isbn: book.isbn, title: book.title, author_id: book.author_id ?? "", description: book.description ?? "" });
  }
 
  // Étape 11 : l'auteur est créé dans le RÉFÉRENTIEL CENTRAL, puis répliqué par Kafka.
  async function createAuthor(e: FormEvent) {
    e.preventDefault();
    try {
      const author = await api<Author>("/referentiel/authors", {
        method: "POST",
        body: JSON.stringify({ full_name: newAuthor.full_name, nationality: newAuthor.nationality }),
      });
      setMessage(`Auteur « ${author.full_name} » ajouté au référentiel, réplication vers les universités…`);
      setNewAuthor(EMPTY_AUTHOR);
      await refreshAuthors();
      setForm((f) => ({ ...f, author_id: author.id }));
    } catch (err) {
      setMessage((err as Error).message);
    }
  }
 
  async function addCopy(book: Book) {
    const code = (newCopy[book.id] ?? "").trim();
    if (!code) return;
    await run(
      () => api(`/librarian/books/${book.id}/copies`, { method: "POST", body: JSON.stringify({ copy_code: code }) }),
      `Exemplaire ${code} ajouté à « ${book.title} ».`
    );
    setNewCopy({ ...newCopy, [book.id]: "" });
  }
 
  async function changeStatus(copyId: string, status: string) {
    await run(
      () => api(`/librarian/copies/${copyId}`, { method: "PATCH", body: JSON.stringify({ status }) }),
      `État de l'exemplaire mis à jour : ${STATUS_LABEL[status]}.`
    );
  }
 
  async function registerReturn(id: string) {
    try {
      await api(`/librarian/returns/${id}`, { method: "POST" });
      setMessage("Retour envoyé à la bibliothèque, confirmation en cours…");
      setTimeout(refreshBooks, 2000);
    } catch (e) {
      setMessage((e as Error).message);
    }
  }
 
  return (
    <section>
      <h2>Espace bibliothécaire ({university})</h2>
      {message && <p className="message">{message}</p>}
 
      {stats && (
        <div className="cards">
          <div className="card"><b>{stats.books}</b><span>ouvrages</span></div>
          <div className="card"><b>{stats.copies}</b><span>exemplaires</span></div>
          <div className="card"><b>{stats.copies_by_status.AVAILABLE ?? 0}</b><span>disponibles</span></div>
          <div className="card"><b>{stats.active_loans}</b><span>prêts actifs</span></div>
          <div className={`card ${stats.overdue_loans > 0 ? "alert" : ""}`}><b>{stats.overdue_loans}</b><span>en retard</span></div>
          <div className="card"><b>{(stats.copies_by_status.MAINTENANCE ?? 0) + (stats.copies_by_status.LOST ?? 0)}</b><span>en réparation / perdus</span></div>
          <div className="card"><b>{stats.returns_total}</b><span>retours enregistrés</span></div>
          <div className="card"><b>{stats.requests_in_progress}</b><span>demandes en cours</span></div>
        </div>
      )}
 
      <h3>{editingId ? "Modifier l'ouvrage" : "Ajouter un ouvrage"}</h3>
      <form className="book-form" onSubmit={saveBook}>
        <input required placeholder="ISBN" value={form.isbn}
               onChange={(e) => setForm({ ...form, isbn: e.target.value })} />
        <input required placeholder="Titre" value={form.title}
               onChange={(e) => setForm({ ...form, title: e.target.value })} />
        <select required value={form.author_id}
                onChange={(e) => setForm({ ...form, author_id: e.target.value })}>
          <option value="">Auteur (référentiel central)…</option>
          {authors.map((a) => (
            <option key={a.id} value={a.id}>{a.full_name}</option>
          ))}
        </select>
        <input placeholder="Description (facultatif)" value={form.description}
               onChange={(e) => setForm({ ...form, description: e.target.value })} />
        <div className="row">
          <button type="submit">{editingId ? "Enregistrer" : "Ajouter"}</button>
          {editingId && (
            <button type="button" className="secondary" onClick={() => { setEditingId(null); setForm(EMPTY); }}>
              Annuler
            </button>
          )}
        </div>
      </form>
 
      <h3>Auteur absent de la liste ? L&apos;ajouter au référentiel central</h3>
      <form className="row" onSubmit={createAuthor}>
        <input required placeholder="Nom complet" value={newAuthor.full_name}
               onChange={(e) => setNewAuthor({ ...newAuthor, full_name: e.target.value })} />
        <input className="small" placeholder="Nationalité" value={newAuthor.nationality}
               onChange={(e) => setNewAuthor({ ...newAuthor, nationality: e.target.value })} />
        <button type="submit">Ajouter l&apos;auteur</button>
      </form>
 
      <h3>Catalogue de {university}</h3>
      <table>
        <thead>
          <tr><th>Ouvrage</th><th>Exemplaires et état</th><th>Nouvel exemplaire</th></tr>
        </thead>
        <tbody>
          {books.map((book) => (
            <tr key={book.id}>
              <td>
                <b>{book.title}</b><br />
                <small>{book.author} · ISBN {book.isbn}</small><br />
                {book.description && <small>{book.description}</small>}
                <div><button className="link" onClick={() => startEdit(book)}>Modifier</button></div>
              </td>
              <td>
                {book.copies.map((c) => (
                  <div key={c.id} className="copy-line">
                    <code>{c.copy_code}</code>{" "}
                    {c.status === "BORROWED" ? (
                      <span className="status BORROWED">Emprunté</span>
                    ) : (
                      <select value={c.status} onChange={(e) => changeStatus(c.id, e.target.value)}>
                        <option value="AVAILABLE">Disponible</option>
                        <option value="MAINTENANCE">En réparation</option>
                        <option value="LOST">Perdu</option>
                      </select>
                    )}
                  </div>
                ))}
                {book.copies.length === 0 && <small>Aucun exemplaire</small>}
              </td>
              <td>
                <div className="row">
                  <input className="small" placeholder="Code (ex. UGB-0042)" value={newCopy[book.id] ?? ""}
                         onChange={(e) => setNewCopy({ ...newCopy, [book.id]: e.target.value })} />
                  <button onClick={() => addCopy(book)}>Ajouter</button>
                </div>
              </td>
            </tr>
          ))}
          {books.length === 0 && <tr><td colSpan={3}>Catalogue vide.</td></tr>}
        </tbody>
      </table>
 
      <h3>Emprunts en cours</h3>
      <table>
        <thead>
          <tr><th>Ouvrage</th><th>Exemplaire</th><th>Étudiant (pseudonyme)</th><th>Échéance</th><th></th></tr>
        </thead>
        <tbody>
          {loans.map((r) => {
            const late = r.due_date && new Date(r.due_date) < new Date();
            return (
              <tr key={r.id} className={late ? "alert-row" : ""}>
                <td>{r.book_title ?? "—"}</td>
                <td><code>{r.copy_code ?? r.copy_id.slice(0, 8)}</code></td>
                <td>{r.global_student_id.slice(0, 8)}…</td>
                <td>{formatDate(r.due_date)}{late && " (en retard)"}</td>
                <td><button onClick={() => registerReturn(r.id)}>Enregistrer le retour</button></td>
              </tr>
            );
          })}
          {loans.length === 0 && <tr><td colSpan={5}>Aucun emprunt en cours.</td></tr>}
        </tbody>
      </table>
 
      <h3>Activité récente de la bibliothèque</h3>
      <table>
        <thead><tr><th>Date</th><th>Ouvrage</th><th>Opération</th><th>Détail</th></tr></thead>
        <tbody>
          {activity.map((a) => (
            <tr key={a.id}>
              <td>{new Date(a.updated_at).toLocaleString("fr-FR")}</td>
              <td>{a.book_title ?? "—"}{a.copy_code && <> · <code>{a.copy_code}</code></>}</td>
              <td><span className={`status ${a.status}`}>{a.status}</span></td>
              <td>{a.reason ?? ""}</td>
            </tr>
          ))}
          {activity.length === 0 && <tr><td colSpan={4}>Aucune activité.</td></tr>}
        </tbody>
      </table>
    </section>
  );
}
 