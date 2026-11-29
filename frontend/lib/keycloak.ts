// Connexion à Keycloak (OpenID Connect) depuis le navigateur.
import Keycloak from "keycloak-js";

export const keycloak = new Keycloak({
  url: "http://localhost:8080",
  realm: "srbi",
  clientId: "srbi-frontend",
});

// React (en mode dev) peut appeler deux fois l'initialisation : on la garde en mémoire.
let initPromise: Promise<boolean> | null = null;

export function initKeycloak(): Promise<boolean> {
  if (!initPromise) {
    initPromise = keycloak.init({
      onLoad: "login-required", // pas connecté ? redirection vers la page de Keycloak
      pkceMethod: "S256",
      checkLoginIframe: false,
    });
  }
  return initPromise;
}