"use client";
// Page principale : affiche les espaces selon les rôles de l'utilisateur connecté.
import { keycloak } from "@/lib/keycloak";
import { useUser } from "./components/AuthProvider";
import Student from "./components/Student";
import Admin from "./components/Admin";
import Librarian from "./components/Librarian";
export default function Home() {
  const user = useUser()!;
  return (
    <main>
      <header>
        <h1>SRBI</h1>
        <span>
          {user.username} ({user.roles.filter((r) => r === r.toUpperCase()).join(", ")})
        </span>
        <button onClick={() => keycloak.logout({ redirectUri: "http://localhost:3000" })}>
          Se déconnecter
        </button>
      </header>
      {user.roles.includes("STUDENT") && <Student />}
      {user.roles.includes("LIBRARIAN") && <Librarian university={user.university} />}
      {user.roles.includes("SRBI_ADMIN") && <Admin />}
    </main>
  );
}