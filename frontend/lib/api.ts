// Appels au service de coordination, avec le jeton Keycloak.
import { keycloak } from "./keycloak";
 
const API = "http://localhost:8000/api/v1";
 
export async function api<T = unknown>(path: string, options: RequestInit = {}): Promise<T> {
  await keycloak.updateToken(30); // renouvelle le jeton s'il expire dans moins de 30 s
  const response = await fetch(`${API}${path}`, {
    ...options,
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${keycloak.token}`,
      ...options.headers,
    },
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    // FastAPI renvoie soit un texte, soit une liste d'erreurs de validation (422).
    const detail = Array.isArray(data.detail)
      ? data.detail.map((d: { msg: string }) => d.msg).join(", ")
      : data.detail;
    throw new Error(detail ?? `Erreur ${response.status}`);
  }
  return data as T;
}
 
export type Reservation = {
  id: string;
  global_student_id: string;
  university_code: string;
  copy_id: string;
  status: string;
  saga_state?: string;
  book_title?: string | null;
  copy_code?: string | null;
  due_date?: string | null;
  reason: string | null;
  created_at: string;
};
 
export const UNIVERSITY_NAMES: Record<string, string> = {
  UGB: "Université Gaston Berger",
  UCAD: "Université Cheikh Anta Diop de Dakar",
  UADB: "Université Alioune Diop de Bambey",
};
 
export function formatDate(iso?: string | null): string {
  return iso ? new Date(iso).toLocaleDateString("fr-FR") : "—";
}
 
export type Book = {
  id: string;
  isbn: string;
  title: string;
  author: string;
  author_id?: string | null;
  description?: string;
  university_code: string;
  copies: { id: string; copy_code: string; status: string }[];
};
 
export type Author = {
  id: string;
  full_name: string;
  nationality: string;
  birth_year: number | null;
  version: number;
};
 