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
    throw new Error(data.detail ?? `Erreur ${response.status}`);
  }
  return data as T;
}

export type Reservation = {
  id: string;
  global_student_id: string;
  university_code: string;
  copy_id: string;
  status: string;
  reason: string | null;
  created_at: string;
};

export type Book = {
  id: string;
  isbn: string;
  title: string;
  author: string;
  university_code: string;
  copies: { id: string; copy_code: string; status: string }[];
};