"use client";
// Démarre Keycloak et partage l'utilisateur connecté avec toute l'application.
import { createContext, useContext, useEffect, useState } from "react";
import { initKeycloak, keycloak } from "@/lib/keycloak";

type User = { username: string; roles: string[]; university?: string };
const AuthContext = createContext<User | null>(null);

export function useUser() {
  return useContext(AuthContext);
}

export default function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null);

  useEffect(() => {
    initKeycloak().then((authenticated) => {
      if (!authenticated) return;
      const token = keycloak.tokenParsed as {
        preferred_username: string;
        realm_access?: { roles: string[] };
        groups?: string[];
      };
      setUser({
        username: token.preferred_username,
        roles: token.realm_access?.roles ?? [],
        university: token.groups?.[0], // le groupe Keycloak = l'université
      });
    });
  }, []);

  if (!user) return <p className="center">Connexion à Keycloak…</p>;
  return <AuthContext.Provider value={user}>{children}</AuthContext.Provider>;
}