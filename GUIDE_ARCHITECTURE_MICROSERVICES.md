# Guide Complet : Architecture Microservices avec Spring Boot & Angular

> **Cours pratique** pour construire une plateforme e-commerce en microservices :
> `config-server`, `discovery-server`, `gateway`, `user-service`, `product-service`,
> `order-service`, `paiement-service`, `notification-service`
> avec Kafka (Outbox + Saga), Resilience4j, Observabilité (Metrics/Logs/Traces) et
> sécurité Keycloak / OAuth2 / OpenID Connect.

**Stack retenue (fin 2025 / état de l'art stable) :**
Java 21+, Spring Boot 4.x, Spring Cloud 2025.x, PostgreSQL, Apache Kafka (KRaft, sans Zookeeper),
Keycloak 26.x, Docker Compose, Angular 19+, Prometheus + Grafana + Loki + Tempo ("stack LGTM"),
Micrometer + OpenTelemetry, Resilience4j.

---

## Sommaire

1. [Vue d'ensemble de l'architecture](#1-vue-densemble-de-larchitecture)
2. [Stack technologique](#2-stack-technologique)
3. [Organisation du repository](#3-organisation-du-repository)
4. [Les services métier](#4-les-services-métier)
5. [Config Server — centralisation de la configuration](#5-config-server)
6. [Service Discovery (Eureka)](#6-service-discovery-eureka)
7. [API Gateway (Spring Cloud Gateway)](#7-api-gateway-spring-cloud-gateway)
8. [Sécurité : Keycloak + OAuth2 + OpenID Connect](#8-sécurité-keycloak--oauth2--openid-connect)
9. [Communication asynchrone : Apache Kafka](#9-communication-asynchrone-apache-kafka)
10. [Transactional Outbox Pattern](#10-transactional-outbox-pattern)
11. [Saga Pattern](#11-saga-pattern)
12. [Résilience : Resilience4j](#12-résilience-resilience4j)
13. [Observabilité](#13-observabilité)
14. [Containerisation (Docker Compose)](#14-containerisation-docker-compose)
15. [Frontend Angular + OIDC](#15-frontend-angular--oidc)
16. [Feuille de route pratique (roadmap)](#16-feuille-de-route-pratique-roadmap)
17. [Checklist finale & pièges courants](#17-checklist-finale--pièges-courants)
18. [Gestion des secrets et des clés](#18-gestion-des-secrets-et-des-clés)
19. [Récapitulatif des technologies implémentées](#19-récapitulatif-des-technologies-implémentées)
20. [Ressources](#20-ressources)

---

## 1. Vue d'ensemble de l'architecture

### 1.0 Pourquoi des microservices plutôt qu'un monolithe ?

C'est la question qu'un cours d'ingénierie doit poser **avant** tout schéma. Un monolithe (une seule application, un seul déploiement, une seule base) n'est pas "le mauvais choix" par défaut — c'est même le choix recommandé pour démarrer un produit : il est plus simple à développer, à tester, à déployer, et ne souffre d'aucun des problèmes de cohérence distribuée que ce guide passe la moitié de son temps à résoudre (Outbox, Saga, eventual consistency...).

On bascule vers les microservices quand un **coût organisationnel ou technique précis** dépasse le coût de la complexité distribuée ajoutée :

| Symptôme dans le monolithe | Ce que les microservices apportent |
|---|---|
| Plusieurs équipes se marchent dessus sur le même repo/déploiement | Chaque service a son cycle de vie, son déploiement, son équipe propriétaire (loi de Conway : l'architecture logicielle finit par refléter l'organigramme — autant le faire exprès) |
| Un module à forte charge (ex : le catalogue produit) force à sur-dimensionner **toute** l'application | Scalabilité indépendante : on scale `product-service` sans dupliquer `notification-service` |
| Une techno ne convient plus à un seul besoin (ex : du traitement d'image) | Chaque service peut choisir sa stack (ici tout est Java/Spring pour la cohérence pédagogique, mais rien ne l'impose) |
| Un bug dans un module fait tomber toute l'application | Isolation des pannes — à condition d'ajouter la résilience (§12) qui en est la contrepartie obligatoire, pas optionnelle |

**Le prix à payer**, et il faut le nommer clairement plutôt que le découvrir en production :
- Plus de latence réseau partout où un appel en mémoire devenait un appel HTTP/Kafka.
- La transaction ACID classique disparaît dès qu'une opération métier traverse plusieurs bases → il faut l'Outbox (§10) et la Saga (§11).
- Il faut un annuaire de services (§6), un point d'entrée unique (§7), une configuration centralisée (§5), et une observabilité renforcée (§13) — sans quoi un système distribué devient impossible à déboguer.
- La sécurité doit être revalidée à chaque frontière de service (§8) : on ne peut plus faire confiance à "je suis dans le même processus".

Dans ce cours, le projet est volontairement un e-commerce avec peu de services pour rester gérable, mais chaque brique ajoutée (Kafka, Keycloak, Resilience4j, LGTM...) existe pour compenser *exactement* un des inconvénients listés ci-dessus — gardez ce tableau en tête en avançant dans le document.

```
                                   ┌─────────────────────┐
                                   │   Angular SPA (18+)  │
                                   └──────────┬───────────┘
                                              │ HTTPS + JWT (OIDC)
                                              ▼
                              ┌───────────────────────────────┐
                              │   API GATEWAY (Spring Cloud     │
                              │   Gateway) — point d'entrée     │
                              │   unique, routing, auth relay,  │
                              │   rate-limiting, CORS           │
                              └───────────────┬─────────────────┘
                                              │
                    ┌─────────────────────────┼─────────────────────────┐
                    │                         │                         │
                    ▼                         ▼                         ▼
           ┌─────────────────┐      ┌──────────────────┐      ┌──────────────────┐
           │  user-service     │      │  product-service   │      │  order-service     │
           └─────────────────┘      └──────────────────┘      └──────────────────┘
                    │                         │                         │
                    │                         │                         │ saga orchestration
                    │                         │                         ▼
                    │                         │                ┌──────────────────┐
                    │                         │                │  paiement-service  │
                    │                         │                └──────────────────┘
                    │                         │                         │
                    └─────────────┬───────────┴─────────────┬───────────┘
                                  │                         │
                                  ▼                         ▼
                         ┌────────────────────────────────────────┐
                         │          APACHE KAFKA (events bus)       │
                         │  topics: order.created, payment.*,       │
                         │  stock.reserved, notification.* ...      │
                         └────────────────────┬──────────────────────┘
                                              │
                                              ▼
                                   ┌──────────────────────┐
                                   │ notification-service   │
                                   └──────────────────────┘

   Infrastructure transverse (tous les services s'y connectent) :
   ┌───────────────┐  ┌───────────────────┐  ┌───────────────┐  ┌───────────────┐
   │ config-server  │  │ discovery-server    │  │   Keycloak     │  │ Prometheus /   │
   │ (configs Git)  │  │ (Eureka)            │  │ (OAuth2/OIDC)  │  │ Grafana/Loki/  │
   └───────────────┘  └───────────────────┘  └───────────────┘  │ Tempo (LGTM)   │
                                                                   └───────────────┘
```

**Principes directeurs :**

- **Database per service** : chaque microservice possède sa propre base PostgreSQL (schéma isolé), jamais d'accès direct à la base d'un autre service.
- **Communication synchrone** : REST via le Gateway, pour les besoins "query" immédiats (ex : lire un profil utilisateur).
- **Communication asynchrone** : Kafka pour tout ce qui est événementiel (création de commande, paiement, notification) — c'est ce qui découple les services et permet le pattern Saga.
- **Cohérence à terme (eventual consistency)** : pas de transaction distribuée 2PC ; on utilise Outbox + Saga pour garantir la fiabilité.
- **Un seul point d'entrée** : tout le trafic externe passe par le Gateway, qui délègue l'authentification à Keycloak.

---

## 2. Stack technologique

| Besoin | Techno recommandée | Alternative |
|---|---|---|
| Langage / Runtime | Java 21 (LTS) ou 25 (LTS) | — |
| Framework | Spring Boot 4.x | — |
| Cloud toolkit | Spring Cloud 2025.x (release train compatible Boot 4) | — |
| Config centralisée | Spring Cloud Config Server (backend Git) | Consul KV, Kubernetes ConfigMaps |
| Service Discovery | Spring Cloud Netflix Eureka | Consul, Kubernetes DNS natif |
| API Gateway | Spring Cloud Gateway (WebFlux) | Spring Cloud Gateway MVC (servlet) |
| Base de données | PostgreSQL 16+ (une instance/schéma par service) | — |
| Message broker | Apache Kafka 3.7+ (mode KRaft, sans Zookeeper) | RabbitMQ (si pas besoin de replay/stream) |
| CDC / Outbox avancé | Debezium (Kafka Connect) | Polling publisher (plus simple, suffisant pour un cours) |
| Résilience | Resilience4j (Circuit Breaker, Retry, Bulkhead, RateLimiter, TimeLimiter) | — |
| Sécurité / IAM | Keycloak 26.x (OAuth2 + OpenID Connect) | Auth0, Okta |
| Observabilité — métriques | Micrometer + Prometheus + Grafana | — |
| Observabilité — traces | Micrometer Tracing + OpenTelemetry + Tempo (ou Zipkin) | — |
| Observabilité — logs | Logback (JSON) + Loki + Grafana | ELK (Elasticsearch/Logstash/Kibana) |
| Conteneurisation | Docker + Docker Compose (dev), Kubernetes (prod) | — |
| Frontend | Angular 19+ avec `angular-oauth2-oidc` ou `keycloak-angular` | — |
| CI/CD | GitHub Actions / GitLab CI | Jenkins |

---

## 3. Organisation du repository

Deux approches possibles — choisissez selon votre contexte :

### Option A — Multi-repo (un repo Git par service)
Chaque service (`product-service` que vous avez déjà, `user-service`, etc.) est un repo Git indépendant avec son propre cycle de vie/CI. C'est ce que vous avez commencé (`product-service` existe déjà seul).

### Option B — Monorepo (recommandé pour apprendre/itérer vite)
```
pratiquespringbootangular/
├── GUIDE_ARCHITECTURE_MICROSERVICES.md     <- ce document
├── docker-compose.yml                       <- infra complète (Kafka, PG, Keycloak, LGTM...)
├── config-repo/                             <- dépôt Git local servi par le Config Server
│   ├── application.yml                      <- config commune à tous les services
│   ├── product-service.yml
│   ├── order-service.yml
│   └── ...
├── config-server/
├── discovery-server/
├── gateway/
├── user-service/
├── product-service/                         <- déjà existant
├── order-service/
├── paiement-service/
├── notification-service/
└── frontend-angular/
```

Pour la suite du guide, je pars sur un **monorepo** avec `docker-compose.yml` à la racine : c'est le plus simple pour démarrer toute l'infrastructure d'un coup pendant l'apprentissage.

---

## 4. Les services métier

| Service | Port | Base de données | Responsabilité |
|---|---|---|---|
| `config-server` | 8888 | — | Sert les fichiers de config Git à tous les services |
| `discovery-server` | 8761 | — | Annuaire Eureka (qui est où) |
| `gateway` | 8080 | — | Point d'entrée unique, routage, sécurité, rate-limit |
| `user-service` | 8081 | `user_db` | Comptes, profils, rôles (en lien avec Keycloak) |
| `product-service` | 8082 | `product_db` | Catalogue produits, stock |
| `order-service` | 8083 | `order_db` | Création/suivi de commandes, orchestration de la Saga |
| `paiement-service` | 8084 | `paiement_db` | Traitement des paiements (simulé ou Stripe sandbox) |
| `notification-service` | 8085 | `notification_db` (optionnel) | Envoi d'emails/SMS/push suite aux événements |

Chaque service expose :
- Des endpoints REST métier (`/api/v1/...`)
- `/actuator/health`, `/actuator/prometheus`, `/actuator/info` (Actuator)
- Un client Eureka (s'enregistre au démarrage)
- Un client Config (récupère sa config au démarrage, avant même le contexte Spring)

---

## 5. Config Server

### 5.1 Objectif
Externaliser **toute** la configuration (URLs DB, credentials, endpoints Kafka, feature flags...) hors des JAR, dans un dépôt Git, afin de pouvoir changer la config **sans rebuild** et de centraliser le versioning.

### 5.2 Création du module `config-server`

`pom.xml` (dépendances clés) :
```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-config-server</artifactId>
</dependency>
```

Classe principale :
```java
@SpringBootApplication
@EnableConfigServer
public class ConfigServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(ConfigServerApplication.class, args);
    }
}
```

`application.yml` du config-server :
```yaml
server:
  port: 8888

spring:
  application:
    name: config-server
  cloud:
    config:
      server:
        git:
          uri: file://${user.home}/pratiquespringbootangular/config-repo
          # en prod : uri: https://github.com/votre-org/config-repo.git
          default-label: main
          clone-on-start: true
  profiles:
    active: native   # pour démarrer en local avec un dossier, sinon utiliser git réel
```

> **Astuce pédagogique** : pour commencer simplement, utilisez `spring.profiles.active: native` avec `spring.cloud.config.server.native.search-locations: file:./config-repo` — cela évite de gérer un vrai repo Git tant que vous apprenez.

### 5.3 Côté client (chaque microservice)

`pom.xml` :
```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-config</artifactId>
</dependency>
```

`src/main/resources/application.yml` (minimal — le reste vient du config-server) :
```yaml
spring:
  application:
    name: product-service
  config:
    import: "optional:configserver:http://localhost:8888"
```

`config-repo/product-service.yml` (centralisé) :
```yaml
server:
  port: 8082

spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/product_db
    username: product_user
    password: ${PRODUCT_DB_PASSWORD}
  jpa:
    hibernate:
      ddl-auto: validate
    show-sql: false
  kafka:
    bootstrap-servers: localhost:9092

eureka:
  client:
    service-url:
      defaultZone: http://localhost:8761/eureka
```

**Bonne pratique sécurité** : ne jamais stocker de mot de passe en clair dans le repo de config. Utiliser des variables d'environnement (`${PRODUCT_DB_PASSWORD}`) injectées par Docker/Kubernetes, ou chiffrer via `spring.cloud.config.server.encrypt` avec une clé symétrique/asymétrique.

---

## 6. Service Discovery (Eureka)

### 6.1 Pourquoi
Avec des conteneurs qui montent/descendent, les IP changent en permanence. Eureka permet à chaque service de **s'enregistrer** et aux autres de le **retrouver par son nom logique** (`product-service`) plutôt que par IP/port fixe.

### 6.1bis Deux familles de service discovery

Il existe deux façons structurellement différentes de résoudre "qui est où", et le choix n'est pas anodin :

- **Server-side discovery** : l'appelant tape une URL stable (souvent via un load balancer réseau), et c'est l'infrastructure qui route vers une instance vivante — l'appelant ignore totalement qu'il y a plusieurs instances. C'est le modèle de Kubernetes (`Service` + `kube-proxy`/DNS) ou d'un load balancer cloud (ALB, etc.).
- **Client-side discovery** (notre choix ici, avec Eureka) : l'appelant interroge lui-même l'annuaire, obtient la liste des instances vivantes, et **choisit** laquelle appeler (round-robin via Spring Cloud LoadBalancer dans notre cas). C'est le modèle historique Netflix OSS.

| | Server-side (K8s Service) | Client-side (Eureka) |
|---|---|---|
| Logique de routage | Centralisée dans l'infra | Dans chaque client (bibliothèque) |
| Couplage client | Faible (juste une URL DNS) | Fort (dépend d'une lib Eureka) |
| Flexibilité (ex : retry custom, zone-affinity) | Limitée à ce que propose l'infra | Totale, côté code applicatif |
| Pertinence hors Kubernetes (Docker Compose, VM) | Inexistant sans l'infra | Fonctionne partout où tourne une JVM |

On garde Eureka ici parce que ce cours tourne sur Docker Compose (pas de `Service` Kubernetes disponible) et parce que voir la résolution d'instance *dans le code* (via `@LoadBalanced`) a une vraie valeur pédagogique. En production sur Kubernetes, la pratique courante est de **retirer Eureka** et de laisser le DNS interne du cluster faire ce travail — ce n'est pas un détail d'implémentation, c'est un changement d'architecture assumé.

### 6.1ter Eureka et le théorème CAP

Un registre de services distribué est lui-même un système distribué, donc soumis au théorème CAP (Cohérence / Disponibilité / tolérance au Partitionnement — en cas de coupure réseau, il faut sacrifier l'un des deux premiers). **Eureka est conçu AP** : en cas de doute (pas de heartbeat reçu), il préfère **garder une instance potentiellement morte dans le registre** plutôt que risquer de retirer par erreur une instance saine suite à un simple problème réseau transitoire (c'est le rôle du *self-preservation mode*, désactivé ici par `enable-self-preservation: false` pour le confort du dev — en prod on le laisse actif). Conséquence concrète que nous avons rencontrée en testant ce projet : après un redémarrage, un client peut encore tenter d'appeler une instance qui vient de disparaître pendant quelques dizaines de secondes (d'où les "No servers available" vus pendant le développement) — c'est le prix du choix "disponibilité plutôt que cohérence stricte", pas un bug.

### 6.2 `discovery-server`
```java
@SpringBootApplication
@EnableEurekaServer
public class DiscoveryServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(DiscoveryServerApplication.class, args);
    }
}
```

```yaml
server:
  port: 8761

eureka:
  client:
    register-with-eureka: false   # le serveur ne s'enregistre pas chez lui-même
    fetch-registry: false
  server:
    enable-self-preservation: false   # utile en dev, à activer en prod
```

### 6.3 Côté client
```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-netflix-eureka-client</artifactId>
</dependency>
```

Une fois enregistré, `order-service` peut appeler `product-service` via son nom logique (via Feign ou `RestClient` + `@LoadBalanced`), sans connaître son IP.

> **Alternative moderne** : en Kubernetes, on utilise souvent le DNS natif + `Service` K8s au lieu d'Eureka. Gardez Eureka pour l'apprentissage / Docker Compose, puis migrez si vous déployez sur K8s.

---

## 7. API Gateway (Spring Cloud Gateway)

### 7.1 Rôle
- Routage vers les microservices (découverte via Eureka)
- Point unique de validation des tokens JWT (ou relai vers Keycloak)
- CORS, rate limiting, logging centralisé des requêtes entrantes

### 7.1bis Le concept : préoccupations transverses centralisées

Sans Gateway, un client (navigateur, app mobile) devrait connaître l'adresse de **chaque** microservice, et chaque microservice devrait réimplémenter CORS, l'authentification initiale, le rate limiting, etc. Le Gateway applique le principe **DRY à l'échelle de l'architecture** : tout ce qui est transverse (ne dépend pas d'un domaine métier précis) se code une seule fois, à la frontière du système.

C'est une instance du pattern **Backend For Frontend (BFF)** / **API Gateway** du catalogue de microservices.io : un point d'entrée qui agrège, route et protège, pour que les clients externes n'aient jamais à connaître la topologie interne (combien de services, où ils sont, comment ils s'appellent).

**La contrepartie à assumer explicitement** : le Gateway devient un *single point of failure* potentiel et un goulot d'étranglement si mal dimensionné — toute requête externe y transite. C'est pour ça qu'il doit être le service le plus simple et le plus robuste de l'architecture (peu de logique métier, juste du routage et de la sécurité), et qu'on lui applique nous-mêmes un Circuit Breaker (§12) sur les routes vers les services en aval : si le Gateway tombe en attente sur un service lent, c'est *tout* le trafic qui en pâtit, pas juste cette route.

### 7.2 Configuration des routes
```yaml
spring:
  cloud:
    gateway:
      discovery:
        locator:
          enabled: true
          lower-case-service-id: true
      routes:
        - id: product-service
          uri: lb://product-service
          predicates:
            - Path=/api/v1/products/**
          filters:
            - name: CircuitBreaker
              args:
                name: productServiceCB
                fallbackUri: forward:/fallback/products
        - id: order-service
          uri: lb://order-service
          predicates:
            - Path=/api/v1/orders/**
        - id: user-service
          uri: lb://user-service
          predicates:
            - Path=/api/v1/users/**
```

### 7.3 Sécurisation du Gateway (Resource Server OAuth2)
```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-oauth2-resource-server</artifactId>
</dependency>
```

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: http://localhost:8180/realms/ecommerce-realm
```

```java
@Configuration
@EnableWebFluxSecurity
public class GatewaySecurityConfig {

    @Bean
    public SecurityWebFilterChain springSecurityFilterChain(ServerHttpSecurity http) {
        return http
            .csrf(ServerHttpSecurity.CsrfSpec::disable)
            .authorizeExchange(ex -> ex
                .pathMatchers("/actuator/**").permitAll()
                .pathMatchers("/api/v1/products/**").permitAll() // lecture publique du catalogue
                .anyExchange().authenticated()
            )
            .oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()))
            .build();
    }
}
```

Le Gateway valide le token une seule fois, puis **relaie** le JWT (header `Authorization`) aux services en aval, qui le revalident aussi (défense en profondeur — ne jamais faire confiance implicite au trafic interne).

---

## 8. Sécurité : Keycloak + OAuth2 + OpenID Connect

### 8.1 Concepts clés

- **OAuth2** : protocole d'**autorisation** (délégation d'accès via des tokens).
- **OpenID Connect (OIDC)** : couche d'**authentification** au-dessus d'OAuth2 (ajoute l'`id_token`, les infos utilisateur).
- **Keycloak** : serveur d'identité (IdP) qui implémente OAuth2/OIDC, gère les utilisateurs, rôles, clients.

### 8.1bis Authentification vs autorisation — ne pas confondre les deux questions

Ce sont deux questions différentes, posées par deux couches différentes :

| Question | Terme | Qui répond ici |
|---|---|---|
| "Qui es-tu ?" | **Authentification** | Keycloak, au moment du login (vérifie mot de passe / MFA) |
| "As-tu le droit de faire *ça* ?" | **Autorisation** | Chaque microservice, à chaque requête (RBAC, §8.1-quater) |

OAuth2 à l'origine ne répond qu'à une version étroite de l'autorisation ("ce client a le droit d'agir au nom de cet utilisateur, avec cette portée"). OpenID Connect ajoute l'authentification par-dessus (`id_token`, endpoint `/userinfo`). C'est pour ça qu'on dit que Keycloak est un serveur *OAuth2 + OIDC* : OAuth2 gère la délégation d'accès (les tokens), OIDC gère l'identité (qui est l'utilisateur).

### 8.1ter Les 4 acteurs OAuth2, mappés sur notre architecture réelle

La spec OAuth2 définit 4 rôles abstraits — les connaître évite de se perdre dans la terminologie :

| Rôle OAuth2 | Définition | Dans ce projet |
|---|---|---|
| **Resource Owner** | Celui qui possède les données | L'utilisateur final (`client1`, `admin1`...) |
| **Client** | L'application qui demande l'accès au nom du Resource Owner | `angular-app` (le SPA) |
| **Authorization Server** | Authentifie, et délivre les tokens | Keycloak |
| **Resource Server** | Détient les données protégées, vérifie le token à chaque requête | **Chaque microservice** (Gateway inclus) — chacun joue ce rôle indépendamment, voir §8.1-quinquies |

### 8.1quater Anatomie d'un JWT — ce qu'il y a réellement dans le token

Un JWT (JSON Web Token) est constitué de 3 parties encodées en Base64URL et séparées par des points : `header.payload.signature`. Voici un token réellement émis par notre realm `ecommerce-realm` pour l'utilisateur `admin1` (décodé) :

```json
// header
{ "alg": "RS256", "typ": "Bearer", "kid": "..." }

// payload
{
  "iss": "http://localhost:8180/realms/ecommerce-realm",
  "sub": "722febbc-f8bd-448b-bf33-3b7134df356c",
  "azp": "angular-app",
  "realm_access": { "roles": ["ADMIN"] },
  "preferred_username": "admin1",
  "email": "admin1@ecommerce.local",
  "exp": 1798294158
}
```

Points clés à comprendre, pas juste à copier :
- Le payload est **lisible par n'importe qui** (Base64 n'est pas du chiffrement, juste un encodage) — on ne met **jamais** de secret dedans. Ce qui protège le token, c'est uniquement la **signature**.
- `realm_access.roles` est le claim que nous utilisons pour le RBAC (§8.1-quinquies) — il n'est pas standard OIDC, c'est un claim spécifique à Keycloak ajouté par un *mapper* du realm.
- `iss` (issuer) doit correspondre **exactement** à ce que chaque Resource Server attend (`issuer-uri`) — c'est une protection contre le rejeu d'un token émis par un autre serveur d'autorisation.
- `exp` (expiration, timestamp Unix) est vérifié à chaque requête : passé ce délai, le token est rejeté même si la signature est valide — c'est ce qui borne la fenêtre d'exploitation d'un token volé.

### 8.1quinquies Pourquoi la signature est asymétrique (RS256) et pas un secret partagé (HS256)

Deux familles d'algorithmes de signature sont possibles :
- **HS256** (symétrique) : une seule clé secrète, partagée entre qui signe et qui vérifie. Problème : si 7 services doivent vérifier le token, 7 services détiennent le secret qui permettrait d'en **forger** un faux.
- **RS256** (asymétrique, notre choix, et celui par défaut de Keycloak) : Keycloak signe avec une **clé privée** qu'il est seul à détenir ; chaque Resource Server vérifie avec la **clé publique**, récupérée automatiquement via l'endpoint JWKS (`jwk-set-uri`, `/protocol/openid-connect/certs`). Un service compromis ne peut que *vérifier*, jamais *forger* un token.

C'est pour ça que `jwk-set-uri` apparaît dans la config de **chaque** microservice (Gateway, `order-service`, etc.) : chacun récupère lui-même les clés publiques de Keycloak, sans jamais détenir de secret partagé entre services.

### 8.1sexies RBAC : le modèle d'autorisation retenu, et pourquoi pas un autre

**RBAC (Role-Based Access Control)** attache des permissions à des **rôles** (`ADMIN`, `SELLER`, `CLIENT`), et des rôles à des utilisateurs — c'est le modèle le plus simple qui couvre la majorité des besoins métier. L'alternative plus fine, **ABAC (Attribute-Based Access Control)**, décide selon des *attributs* arbitraires (ex : "le vendeur ne peut modifier que ses propres produits", "l'heure de la journée", "la région du client") — plus puissant, mais plus complexe à auditer et à raisonner. On choisit RBAC ici parce que nos règles ("un client achète", "un vendeur gère le catalogue", "un admin gère tout") sont naturellement des rôles, pas des attributs dynamiques — c'est un vrai choix architectural, pas une simplification par défaut.

### 8.1septies Défense en profondeur — vérifié, pas juste énoncé

Le principe de **défense en profondeur** dit qu'aucune couche ne doit faire une confiance implicite à la couche précédente — chaque frontière de service revérifie elle-même. Dans ce projet, le Gateway valide le JWT (authentification), **mais chaque microservice revalide le JWT et applique SES PROPRES règles RBAC**, indépendamment du Gateway. Nous l'avons vérifié avec de vrais tokens plutôt que de le supposer :

| Requête | Sans token | `CLIENT` | `SELLER` | `ADMIN` |
|---|---|---|---|---|
| `GET /api/products` (public) | 200 | — | — | — |
| `POST /api/products` | 401 | 403 | 200 | 200 |
| `GET /api/users` | 401 | 403 | 403 | 200 |

Si demain une erreur de configuration rend le Gateway trop permissif (ça nous est arrivé pendant le développement — voir §18.10), les microservices restent protégés : la défense en profondeur n'est utile que si elle est redondante *en pratique*, pas seulement sur le papier.

### 8.2 Modèle de flux recommandé
- **Frontend Angular (SPA)** → **Authorization Code Flow + PKCE** (flux standard et sécurisé pour les SPA, pas de secret client stocké côté navigateur).
- **Services internes (service-à-service, ex : order → paiement en synchrone)** → **Client Credentials Flow**.

```
Utilisateur → Angular SPA → redirection Keycloak (login) → code → échange token (PKCE)
   → Angular stocke access_token (en mémoire, pas en localStorage si possible)
   → Angular appelle Gateway avec Authorization: Bearer <access_token>
   → Gateway valide le JWT (signature + issuer + expiration) via le endpoint JWKS de Keycloak
   → Gateway route vers le microservice, qui revalide le token
```

### 8.2bis Pourquoi ce flux et pas un autre : comparatif des grant types OAuth2

| Grant type | Qui l'utilise | Secret client exposé ? | Pertinent ici |
|---|---|---|---|
| **Authorization Code + PKCE** | SPA, app mobile (notre choix pour `angular-app`) | Non — PKCE remplace le secret par un challenge cryptographique généré à la volée | ✅ seul flux sûr pour du code qui tourne dans le navigateur |
| **Client Credentials** | Communication service-à-service, sans utilisateur humain | Oui, mais détenu uniquement par le service (jamais exposé au client final) | Pertinent pour un futur appel `order-service → paiement-service` hors Kafka (§8.5) |
| **Implicit Flow** | Historique pour les SPA, aujourd'hui déprécié | Token renvoyé directement dans l'URL (fragment), donc exposé aux logs/historique navigateur | ❌ à éviter, remplacé par Authorization Code + PKCE depuis OAuth 2.1 |
| **Resource Owner Password Credentials (ROPC)** | Legacy, l'app récupère directement le mot de passe utilisateur | Oui, le client voit le mot de passe en clair | ❌ jamais en production — activé ici (`directAccessGrantsEnabled: true`) uniquement pour tester au `curl` sans navigateur pendant le développement |

La leçon d'ingénierie : **le choix du grant type n'est pas une question de goût, c'est une question de qui peut faire confiance à qui**. Un SPA ne peut garder aucun secret (le code JS est public) → PKCE. Un service backend peut garder un secret → Client Credentials. Un flux qui expose le token dans une URL est strictement moins sûr qu'un flux qui l'échange côté serveur → Authorization Code gagne sur Implicit.

### 8.3 Configuration Keycloak (via docker-compose, détaillé en §14)

Éléments à créer dans le realm `ecommerce-realm` :
1. **Realm** : `ecommerce-realm`
2. **Clients** :
   - `angular-app` (public, PKCE activé, pas de secret, redirect URIs vers `http://localhost:4200/*`)
   - `gateway-service` (confidential, pour la validation côté serveur si besoin)
   - `order-service-client` (confidential, Client Credentials, pour les appels service-à-service)
3. **Rôles** : `CLIENT`, `ADMIN`, `SELLER` (realm roles)
4. **Mappers** : exposer les rôles dans le claim `realm_access.roles` du JWT

### 8.4 Sécuriser chaque microservice (Resource Server)
```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-oauth2-resource-server</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-security</artifactId>
</dependency>
```

```java
@Configuration
@EnableMethodSecurity
public class SecurityConfig {

    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        http
            .csrf(AbstractHttpConfigurer::disable)
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/actuator/**").permitAll()
                .requestMatchers(HttpMethod.GET, "/api/v1/products/**").permitAll()
                .requestMatchers(HttpMethod.POST, "/api/v1/products/**").hasRole("ADMIN")
                .anyRequest().authenticated()
            )
            .oauth2ResourceServer(oauth2 -> oauth2
                .jwt(jwt -> jwt.jwtAuthenticationConverter(keycloakJwtConverter()))
            );
        return http.build();
    }

    private Converter<Jwt, AbstractAuthenticationToken> keycloakJwtConverter() {
        JwtGrantedAuthoritiesConverter base = new JwtGrantedAuthoritiesConverter();
        return jwt -> {
            Collection<GrantedAuthority> authorities = new ArrayList<>(base.convert(jwt));
            Map<String, Object> realmAccess = jwt.getClaim("realm_access");
            if (realmAccess != null) {
                ((List<String>) realmAccess.get("roles")).forEach(role ->
                    authorities.add(new SimpleGrantedAuthority("ROLE_" + role)));
            }
            return new JwtAuthenticationToken(jwt, authorities);
        };
    }
}
```

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: http://keycloak:8180/realms/ecommerce-realm
```

### 8.5 Appels service-à-service sécurisés (Client Credentials)
Pour `order-service` qui appelle `paiement-service` en synchrone (hors Kafka) :
```yaml
spring:
  security:
    oauth2:
      client:
        registration:
          paiement-client:
            provider: keycloak
            client-id: order-service-client
            client-secret: ${ORDER_SERVICE_CLIENT_SECRET}
            authorization-grant-type: client_credentials
        provider:
          keycloak:
            token-uri: http://keycloak:8180/realms/ecommerce-realm/protocol/openid-connect/token
```

---

## 9. Communication asynchrone : Apache Kafka

### 9.0 Le fil conducteur des sections 9 à 11 : pourquoi accepter la cohérence à terme

Dans un monolithe, créer une commande et débiter un stock sont deux écritures dans **la même base**, dans **la même transaction ACID** — soit les deux réussissent, soit aucune. Avec *database per service* (principe directeur de §1), `order-service` et `paiement-service` ont chacun leur propre base : il n'existe plus de transaction unique qui couvre les deux. C'est la conséquence directe, non négociable, du passage aux microservices.

Deux options existent pour gérer cette situation :
1. **Transaction distribuée (2PC — two-phase commit)** : un coordinateur verrouille toutes les ressources, demande à chaque participant de confirmer, puis valide partout en même temps. Académiquement correct, mais en pratique : verrous longs, performance dégradée, et surtout **aucun broker de messages ni la plupart des bases NoSQL ne le supportent** — en 2025, personne ne fait du 2PC inter-services en production.
2. **Cohérence à terme (eventual consistency)** : chaque étape valide sa propre transaction locale immédiatement, et le système converge vers un état cohérent global **après un court délai**, via des événements. C'est le choix de ce guide, concrétisé par l'Outbox (§10) et la Saga (§11).

Accepter l'eventual consistency, c'est accepter qu'il existe une fenêtre de temps (de l'ordre de la seconde dans nos tests réels) où une commande est `PENDING` alors que le paiement est déjà en cours de traitement ailleurs. **C'est un choix produit autant qu'un choix technique** : pour un e-commerce, montrer "commande en cours de traitement" quelques centaines de millisecondes est acceptable ; pour un système de transfert bancaire entre deux comptes de la même banque, ça ne le serait peut-être pas. Posez-vous toujours cette question avant d'appliquer ce pattern ailleurs.

### 9.1 Pourquoi Kafka plutôt que REST partout ?
- **Découplage** : `order-service` ne connaît pas `notification-service`, il publie juste un événement.
- **Résilience** : si `notification-service` est down, l'événement reste dans Kafka et sera traité au retour du service.
- **Rejouabilité** : on peut rejouer les événements (utile pour debug, migrations, nouveaux consommateurs).
- **Scalabilité** : plusieurs instances d'un même service peuvent consommer en parallèle (consumer groups).

### 9.2 Topics proposés

| Topic | Producteur | Consommateur(s) | Contenu |
|---|---|---|---|
| `order.created` | order-service | paiement-service, notification-service | commande créée, en attente de paiement |
| `payment.succeeded` | paiement-service | order-service, notification-service | paiement validé |
| `payment.failed` | paiement-service | order-service, notification-service | paiement refusé |
| `stock.reserved` | product-service | order-service | stock réservé pour la commande |
| `stock.reservation.failed` | product-service | order-service | stock insuffisant |
| `order.completed` | order-service | notification-service | commande finalisée |
| `order.cancelled` | order-service | product-service, notification-service | annulation (compensation Saga) |

### 9.3 Configuration de base (producer)
```yaml
spring:
  kafka:
    bootstrap-servers: kafka:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all                      # fiabilité maximale
      properties:
        enable.idempotence: true     # évite les doublons en cas de retry producteur
        max.in.flight.requests.per.connection: 5
```

### 9.4 Configuration de base (consumer)
```yaml
spring:
  kafka:
    consumer:
      group-id: order-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.ecommerce.*"
    listener:
      ack-mode: MANUAL_IMMEDIATE      # on acquitte nous-mêmes après traitement OK
```

### 9.5 Gestion des erreurs : DLQ (Dead Letter Queue)
```java
@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
    DeadLetterPublishingRecoverer recoverer =
        new DeadLetterPublishingRecoverer(template);
    return new DefaultErrorHandler(recoverer,
        new FixedBackOff(2000L, 3)); // 3 tentatives, 2s d'intervalle, puis DLQ
}
```

---

## 10. Transactional Outbox Pattern

### 10.1 Le problème qu'il résout
Quand `order-service` crée une commande en base **et** doit publier un événement Kafka `order.created`, ces deux actions (écriture DB + publication Kafka) ne peuvent pas être dans une seule transaction ACID classique. Si le service crashe entre les deux, on perd la cohérence : commande créée mais jamais notifiée (ou inversement).

### 10.2 La solution
On écrit l'événement dans une table `outbox_event` **dans la même transaction locale** que l'écriture métier. Un processus séparé (polling ou CDC) lit cette table et publie réellement sur Kafka, puis marque l'événement comme publié.

```
┌─────────────────────────────┐
│   order-service (1 TX)        │
│  1. INSERT INTO orders         │
│  2. INSERT INTO outbox_event   │  <- même transaction = atomique
└──────────────┬────────────────┘
               │
               ▼
     ┌───────────────────────┐
     │ Outbox Publisher        │   (scheduler @every 500ms OU Debezium CDC)
     │  - SELECT non publiés    │
     │  - publish Kafka          │
     │  - UPDATE published=true  │
     └───────────────────────┘
               │
               ▼
         Apache Kafka
```

### 10.3 Table outbox
```sql
CREATE TABLE outbox_event (
    id              UUID PRIMARY KEY,
    aggregate_type  VARCHAR(50)  NOT NULL,   -- 'ORDER'
    aggregate_id    VARCHAR(50)  NOT NULL,   -- order_id
    event_type      VARCHAR(50)  NOT NULL,   -- 'ORDER_CREATED'
    payload         JSONB        NOT NULL,
    created_at      TIMESTAMP    NOT NULL DEFAULT now(),
    published       BOOLEAN      NOT NULL DEFAULT false,
    published_at    TIMESTAMP
);
CREATE INDEX idx_outbox_unpublished ON outbox_event (published) WHERE published = false;
```

### 10.4 Écriture atomique (service métier)
```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public Order createOrder(CreateOrderCommand cmd) {
        Order order = orderRepository.save(Order.from(cmd));

        OrderCreatedEvent event = new OrderCreatedEvent(
            order.getId(), order.getCustomerId(), order.getItems(), order.getTotalAmount());

        OutboxEvent outbox = OutboxEvent.builder()
            .id(UUID.randomUUID())
            .aggregateType("ORDER")
            .aggregateId(order.getId().toString())
            .eventType("ORDER_CREATED")
            .payload(toJson(event))
            .published(false)
            .build();

        outboxRepository.save(outbox); // même transaction DB que order !
        return order;
    }

    private String toJson(Object obj) {
        try { return objectMapper.writeValueAsString(obj); }
        catch (JsonProcessingException e) { throw new RuntimeException(e); }
    }
}
```

### 10.5 Publisher (approche polling — simple, idéale pour apprendre)
```java
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxRepository.findTop100ByPublishedFalseOrderByCreatedAtAsc();

        for (OutboxEvent event : pending) {
            String topic = resolveTopic(event.getEventType());
            kafkaTemplate.send(topic, event.getAggregateId(), event.getPayload())
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        event.markPublished();
                        outboxRepository.save(event);
                    }
                    // en cas d'échec : réessayé au prochain scheduler, pas d'action ici
                });
        }
    }

    private String resolveTopic(String eventType) {
        return switch (eventType) {
            case "ORDER_CREATED" -> "order.created";
            case "ORDER_CANCELLED" -> "order.cancelled";
            default -> throw new IllegalStateException("Topic inconnu pour " + eventType);
        };
    }
}
```

> **Pour aller plus loin (niveau avancé)** : remplacer le polling par **Debezium** (Kafka Connect) qui lit le **transaction log PostgreSQL (WAL)** directement — zéro impact perf sur la base, latence quasi nulle, pas de scheduler à gérer. Recommandé en production, mais plus complexe à mettre en place pour un premier cours.

### 10.6 Idempotence côté consommateur
Comme Kafka garantit *at-least-once*, un consommateur peut recevoir le même événement deux fois. Il faut donc une table `processed_event (event_id PK)` vérifiée avant traitement, pour rendre le traitement idempotent.

---

## 11. Saga Pattern

### 11.1 Pourquoi
Une commande e-commerce implique plusieurs services (stock, paiement, notification) sans transaction distribuée possible. La Saga découpe l'opération globale en une **séquence de transactions locales**, chacune publiant un événement qui déclenche l'étape suivante — et prévoit des **transactions compensatoires** en cas d'échec.

### 11.2 Deux styles

**Chorégraphie** (pas d'orchestrateur central, chaque service réagit aux événements des autres) :
```
order-service: publie order.created
   → product-service: réserve le stock, publie stock.reserved (ou stock.reservation.failed)
      → paiement-service: débite, publie payment.succeeded (ou payment.failed)
         → order-service: passe la commande en CONFIRMED (ou CANCELLED + compensation)
            → notification-service: envoie l'email
```
+ Simple à mettre en place, faible couplage.
− Difficile à suivre/déboguer quand le nombre d'étapes grandit (logique métier "éclatée").

**Orchestration** (un chef d'orchestre explicite pilote la séquence) — **recommandé pour ce projet** car `order-service` est le candidat naturel d'orchestrateur :
```
OrderSagaOrchestrator (dans order-service) :
  1. créer commande (PENDING) + outbox order.created
  2. écouter stock.reserved / stock.reservation.failed
  3. si OK → appeler/écouter paiement
  4. écouter payment.succeeded / payment.failed
  5. si tout OK → commande CONFIRMED + order.completed
     sinon → compensations (libérer stock, rembourser) + commande CANCELLED
```
+ Logique centralisée et lisible, facile à tester, état de la saga explicite (machine à états).
− Couplage plus fort à l'orchestrateur (mais c'est acceptable : `order-service` est légitimement le propriétaire du cycle de vie de la commande).

### 11.2bis Règle de décision

Il n'y a pas de "meilleur" style dans l'absolu — c'est fonction du nombre d'étapes et de qui est responsable métier du résultat final :

- **Peu d'étapes (2-3), pas de propriétaire naturel** → chorégraphie : chaque service reste autonome, aucun service ne porte une responsabilité qui n'est pas la sienne.
- **Plusieurs étapes avec compensations, et un service qui possède déjà le cycle de vie métier de l'objet** (ici : une commande *appartient* conceptuellement à `order-service` du début à la fin) → orchestration, dans le service propriétaire.
- **Red flag à surveiller en chorégraphie** : si vous devez dessiner un diagramme de séquence pour comprendre qui déclenche quoi, c'est le signe qu'il faut basculer vers un orchestrateur explicite — la dette de compréhension grandit plus vite que le nombre d'étapes.

### 11.3 Implémentation (orchestration) — machine à états

```java
public enum SagaStatus {
    STARTED, STOCK_RESERVED, STOCK_FAILED,
    PAYMENT_SUCCEEDED, PAYMENT_FAILED,
    COMPLETED, COMPENSATING, CANCELLED
}

@Entity
public class OrderSagaState {
    @Id private UUID orderId;
    @Enumerated(EnumType.STRING)
    private SagaStatus status;
    private Instant updatedAt;
    // ...
}
```

```java
@Component
@RequiredArgsConstructor
public class OrderSagaOrchestrator {

    private final OrderRepository orderRepository;
    private final OrderSagaStateRepository sagaRepository;
    private final OutboxEventRepository outboxRepository;

    @KafkaListener(topics = "stock.reserved", groupId = "order-saga")
    @Transactional
    public void onStockReserved(StockReservedEvent event) {
        updateSagaStatus(event.orderId(), SagaStatus.STOCK_RESERVED);
        publishEvent(event.orderId(), "PAYMENT_REQUESTED", new PaymentRequestedEvent(
            event.orderId(), event.amount()));
    }

    @KafkaListener(topics = "stock.reservation.failed", groupId = "order-saga")
    @Transactional
    public void onStockReservationFailed(StockReservationFailedEvent event) {
        cancelOrder(event.orderId(), "Stock insuffisant");
    }

    @KafkaListener(topics = "payment.succeeded", groupId = "order-saga")
    @Transactional
    public void onPaymentSucceeded(PaymentSucceededEvent event) {
        updateSagaStatus(event.orderId(), SagaStatus.COMPLETED);
        orderRepository.updateStatus(event.orderId(), OrderStatus.CONFIRMED);
        publishEvent(event.orderId(), "ORDER_COMPLETED",
            new OrderCompletedEvent(event.orderId()));
    }

    @KafkaListener(topics = "payment.failed", groupId = "order-saga")
    @Transactional
    public void onPaymentFailed(PaymentFailedEvent event) {
        // COMPENSATION : libérer le stock réservé précédemment
        publishEvent(event.orderId(), "RELEASE_STOCK",
            new ReleaseStockEvent(event.orderId()));
        cancelOrder(event.orderId(), "Paiement refusé");
    }

    private void cancelOrder(UUID orderId, String reason) {
        updateSagaStatus(orderId, SagaStatus.CANCELLED);
        orderRepository.updateStatus(orderId, OrderStatus.CANCELLED);
        publishEvent(orderId, "ORDER_CANCELLED", new OrderCancelledEvent(orderId, reason));
    }

    private void updateSagaStatus(UUID orderId, SagaStatus status) {
        OrderSagaState state = sagaRepository.findById(orderId)
            .orElseThrow();
        state.setStatus(status);
        state.setUpdatedAt(Instant.now());
        sagaRepository.save(state);
    }

    private void publishEvent(UUID orderId, String type, Object payload) {
        // écrit dans l'outbox (voir §10) — jamais d'envoi Kafka direct ici
        outboxRepository.save(OutboxEvent.of(orderId, type, payload));
    }
}
```

> **Règle d'or** : même à l'intérieur de la Saga, **chaque publication d'événement passe par l'Outbox** (§10). On ne mélange jamais écriture DB + envoi Kafka direct dans le même traitement, sous peine de retomber dans le problème que l'Outbox résout.

### 11.4 Timeout de Saga
Prévoir un job planifié qui détecte les sagas restées trop longtemps en `STARTED`/`STOCK_RESERVED` (ex : paiement-service injoignable) et déclenche automatiquement la compensation après un délai (ex : 5 minutes) — évite les commandes "fantômes" bloquées indéfiniment.

---

## 12. Résilience : Resilience4j

### 12.1 Pourquoi
Dans un système distribué, chaque appel réseau (REST synchrone entre services, ou vers Keycloak/Kafka) peut échouer, être lent, ou saturer le service appelé. Resilience4j fournit 5 patterns complémentaires.

### 12.1bis Le principe sous-jacent : fail fast, et protéger l'appelant autant que l'appelé

L'erreur classique d'un système distribué sans résilience : un service en panne devient lent avant de devenir injoignable, et ses appelants **accumulent des threads bloqués à attendre une réponse qui ne vient jamais** — jusqu'à épuiser leur propre pool de threads, et tomber eux aussi. C'est l'**effet domino** (cascading failure) : une panne locale devient une panne globale. Chaque pattern Resilience4j casse ce mécanisme à un endroit différent :

| Pattern | Ce qu'il empêche précisément |
|---|---|
| **Time Limiter** | Un appel qui ne répond jamais bloque un thread indéfiniment |
| **Circuit Breaker** | Continuer à marteler un service déjà identifié comme en panne |
| **Retry** | Un échec ponctuel et transitoire fait échouer une opération qui aurait réussi au 2ᵉ essai |
| **Bulkhead** | Un appel vers une dépendance lente épuise *toutes* les ressources, y compris celles réservées à d'autres appels |
| **Rate Limiter** | Un pic de trafic dépasse la capacité réelle d'une dépendance (ex : passerelle de paiement externe) |

**Bulkhead et Rate Limiter sont souvent confondus — ils répondent à deux questions différentes.** Le Bulkhead répond à *"combien d'appels simultanés" (isolation de ressources, protège contre un voisin bruyant)* ; le Rate Limiter répond à *"combien d'appels par seconde" (débit, protège la dépendance elle-même)*. On peut tout à fait avoir les deux sur le même appel pour des raisons différentes.

### 12.1ter Le Circuit Breaker est une machine à états — vérifiée en conditions réelles

```
   CLOSED (fonctionnement normal)
      │
      │  taux d'échec > seuil, sur une fenêtre glissante
      ▼
   OPEN (court-circuite tout appel immédiatement, fallback direct — AUCUNE tentative réseau)
      │
      │  après wait-duration-in-open-state
      ▼
   HALF_OPEN (laisse passer quelques appels d'essai)
      │
      ├── succès suffisants → retour à CLOSED
      └── échecs → retour à OPEN
```

Ce n'est pas une description théorique : nous avons reproduit ce cycle complet en coupant réellement `product-service` (`docker stop`) pendant que `order-service` tentait de créer des commandes.
1. **CLOSED** : les premiers appels échouent normalement (`IllegalStateException: No instances available`), chacun retourné via le fallback.
2. Après 5 échecs sur une fenêtre de 10 (`minimum-number-of-calls: 5`, `failure-rate-threshold: 50`) → passage en **OPEN** : les appels suivants échouent en ~1ms avec `CallNotPermittedException`, sans même essayer de contacter le réseau — c'est précisément le "fail fast" qui protège `order-service` de s'épuiser à attendre un service mort.
3. Après `wait-duration-in-open-state: 10s`, et `product-service` relancé → **HALF_OPEN**, premier appel d'essai réussi.
4. Deux appels de plus réussis (`permitted-number-of-calls-in-half-open-state: 3`) → retour à **CLOSED**.

Un piège réel rencontré en implémentant ceci : `minimum-number-of-calls` vaut **100 par défaut**. Avec une fenêtre glissante de 10 configurée mais ce défaut non modifié, le circuit n'ouvrait jamais, quel que soit le taux d'échec observé — il faut l'aligner explicitement sur la taille de la fenêtre pour un comportement testable.

```xml
<dependency>
    <groupId>io.github.resilience4j</groupId>
    <artifactId>resilience4j-spring-boot3</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-aop</artifactId>
</dependency>
```

### 12.2 Circuit Breaker + Retry + TimeLimiter (exemple : order-service appelle product-service en synchrone pour vérifier le prix)

```yaml
resilience4j:
  circuitbreaker:
    instances:
      productService:
        sliding-window-size: 10
        failure-rate-threshold: 50
        wait-duration-in-open-state: 10s
        permitted-number-of-calls-in-half-open-state: 3
        automatic-transition-from-open-to-half-open-enabled: true
  retry:
    instances:
      productService:
        max-attempts: 3
        wait-duration: 500ms
        retry-exceptions:
          - java.io.IOException
          - org.springframework.web.client.ResourceAccessException
  timelimiter:
    instances:
      productService:
        timeout-duration: 2s
  bulkhead:
    instances:
      productService:
        max-concurrent-calls: 20
  ratelimiter:
    instances:
      productService:
        limit-for-period: 50
        limit-refresh-period: 1s
        timeout-duration: 0
```

```java
@Service
@RequiredArgsConstructor
public class ProductClient {

    private final RestClient restClient;

    @CircuitBreaker(name = "productService", fallbackMethod = "fallbackGetProduct")
    @Retry(name = "productService")
    @TimeLimiter(name = "productService")
    @Bulkhead(name = "productService")
    public CompletableFuture<ProductDto> getProduct(Long productId) {
        return CompletableFuture.supplyAsync(() ->
            restClient.get()
                .uri("lb://product-service/api/v1/products/{id}", productId)
                .retrieve()
                .body(ProductDto.class));
    }

    private CompletableFuture<ProductDto> fallbackGetProduct(Long productId, Throwable t) {
        log.warn("Fallback produit {} — cause : {}", productId, t.getMessage());
        return CompletableFuture.completedFuture(ProductDto.unavailable(productId));
    }
}
```

### 12.3 Où appliquer quoi

| Pattern | Usage typique |
|---|---|
| **Circuit Breaker** | Appels REST synchrones inter-services (évite de marteler un service en panne) |
| **Retry** | Erreurs transitoires réseau / DB (jamais sur des opérations non-idempotentes sans précaution) |
| **Bulkhead** | Isoler les ressources (threads/connexions) par dépendance pour éviter l'effet domino |
| **Rate Limiter** | Protéger un service à faible capacité (ex : passerelle de paiement externe) |
| **Time Limiter** | Éviter qu'un appel lent bloque indéfiniment un thread |

Côté **Kafka**, la résilience se gère différemment : retries du consumer + DLQ (voir §9.5), pas de Circuit Breaker classique (le broker absorbe déjà la charge).

---

## 13. Observabilité

Les 3 piliers : **Logs**, **Métriques**, **Traces distribuées** — reliés par un `traceId` commun.

### 13.0 Pourquoi 3 piliers et pas un seul : chacun répond à une question différente

Monitoring (dans un monolithe) et observabilité (dans un système distribué) ne sont pas la même discipline. Dans un monolithe, un `grep` dans un seul fichier de log suffit souvent. Dans ce projet, **une seule requête `POST /api/orders` traverse déjà 4 processus** (Gateway → `order-service` → Kafka → `paiement-service` → Kafka → `order-service` → Kafka → `notification-service`) : aucun pilier seul ne raconte toute l'histoire.

| Pilier | Question à laquelle il répond | Ce qu'il ne sait PAS faire |
|---|---|---|
| **Métriques** (Prometheus) | *"Combien, et à quelle fréquence ?"* — taux d'erreur, latence p99, nombre de requêtes/s | Ne dit rien sur *une* requête précise, juste des agrégats |
| **Logs** (Loki) | *"Qu'est-ce qui s'est passé exactement, avec quels détails ?"* | Non structuré par défaut à travers les services, volumineux, pas fait pour l'analyse de tendance |
| **Traces** (Tempo) | *"Où le temps est-il passé, à travers quels services, dans quel ordre ?"* | Ne capture que ce qui est instrumenté, échantillonné en prod (coût de stockage) |

Les 3 bases de données (Prometheus, Loki, Tempo) ne communiquent pas entre elles nativement — c'est le `traceId` **injecté dans les 3** qui fait le lien : Grafana peut partir d'un pic de latence (métriques), ouvrir la trace de l'une des requêtes concernées (traces), puis sauter directement sur les logs exacts portant ce même `traceId` (logs). Sans cet identifiant commun, corréler "cette erreur dans les logs" avec "ce pic dans les métriques" sur 7 services différents serait un travail manuel, lent, et peu fiable.

### 13.0bis Le compromis de l'échantillonnage (sampling)

`management.tracing.sampling.probability: 1.0` (100%) n'est raisonnable qu'en développement/démo. En production à fort trafic, tracer *chaque* requête a un coût réel (volume de données exporté, stockage Tempo, overhead CPU) — on réduit alors ce taux (ex : `0.1` = 10%), quitte à accepter de "rater" certaines requêtes individuelles dans les traces. C'est un arbitrage classique **complétude vs coût**, le même qui existe pour les logs (niveau `DEBUG` partout = complet mais coûteux) et qu'il faut choisir consciemment, pas laisser à la valeur par défaut d'un tutoriel.

### 13.1 Dépendances communes (chaque service)
```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-tracing-bridge-otel</artifactId>
</dependency>
<dependency>
    <groupId>io.opentelemetry</groupId>
    <artifactId>opentelemetry-exporter-otlp</artifactId>
</dependency>
```

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health, info, prometheus, metrics
  tracing:
    sampling:
      probability: 1.0   # 100% en dev, réduire en prod (ex: 0.1)
  otlp:
    tracing:
      endpoint: http://tempo:4318/v1/traces
  metrics:
    distribution:
      percentiles-histogram:
        http.server.requests: true
```

### 13.2 Métriques (Prometheus + Grafana)
Chaque service expose `/actuator/prometheus`. Prometheus scrape périodiquement ces endpoints (via `prometheus.yml` listant toutes les cibles, ou via `service discovery` Prometheus). Grafana consomme Prometheus comme datasource et affiche des dashboards (latence par endpoint, taux d'erreur, JVM, pool de connexions DB, lag des consumers Kafka...).

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'spring-microservices'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets:
          - 'gateway:8080'
          - 'user-service:8081'
          - 'product-service:8082'
          - 'order-service:8083'
          - 'paiement-service:8084'
          - 'notification-service:8085'
```

### 13.3 Traces distribuées (OpenTelemetry + Tempo/Zipkin)
Dès qu'une requête traverse Gateway → order-service → (Kafka) → paiement-service, Micrometer Tracing propage automatiquement un `traceId`/`spanId` (via headers HTTP `traceparent` en synchrone, et via headers Kafka en asynchrone). Résultat dans Grafana : une vue en cascade (waterfall) qui montre exactement où le temps est passé, requête par requête, à travers tous les services — indispensable pour déboguer un système distribué.

### 13.4 Logs centralisés (format JSON + Loki)
```xml
<dependency>
    <groupId>net.logstash.logback</groupId>
    <artifactId>logstash-logback-encoder</artifactId>
    <version>7.4</version>
</dependency>
```

`logback-spring.xml` :
```xml
<configuration>
    <appender name="JSON" class="ch.qos.logback.core.ConsoleAppender">
        <encoder class="net.logstash.logback.encoder.LogstashEncoder">
            <includeMdcKeyName>traceId</includeMdcKeyName>
            <includeMdcKeyName>spanId</includeMdcKeyName>
        </encoder>
    </appender>
    <root level="INFO">
        <appender-ref ref="JSON"/>
    </root>
</configuration>
```
Un agent **Promtail** (ou **Alloy**, son successeur) lit les logs des conteneurs Docker et les pousse vers **Loki**, interrogeable dans Grafana avec le même `traceId` que les métriques/traces → corrélation immédiate logs ↔ trace ↔ métrique sur un seul dashboard.

### 13.5 Dashboard unifié
Avec Grafana comme point d'entrée unique (datasources Prometheus + Loki + Tempo), on peut cliquer sur un pic de latence dans une métrique → voir les traces de cette période → cliquer sur une trace → voir les logs exacts de ce `traceId`. C'est la "stack LGTM" (Loki-Grafana-Tempo-Mimir/Prometheus), devenue un standard de facto pour l'observabilité Spring Cloud en 2025.

---

## 14. Containerisation (Docker Compose)

Fichier `docker-compose.yml` à la racine (infrastructure complète pour le dev) :

```yaml
version: "3.9"

services:
  # ---------- Infra ----------
  postgres:
    image: postgres:16
    environment:
      POSTGRES_MULTIPLE_DATABASES: user_db,product_db,order_db,paiement_db,notification_db
      POSTGRES_USER: app
      POSTGRES_PASSWORD: app
    ports: ["5432:5432"]
    volumes:
      - pgdata:/var/lib/postgresql/data

  kafka:
    image: apache/kafka:3.8.0
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

  keycloak:
    image: quay.io/keycloak/keycloak:26.0
    command: start-dev
    environment:
      KEYCLOAK_ADMIN: admin
      KEYCLOAK_ADMIN_PASSWORD: admin
    ports: ["8180:8080"]

  # ---------- Observabilité ----------
  prometheus:
    image: prom/prometheus:latest
    volumes: ["./observability/prometheus.yml:/etc/prometheus/prometheus.yml"]
    ports: ["9090:9090"]

  grafana:
    image: grafana/grafana:latest
    ports: ["3000:3000"]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin

  loki:
    image: grafana/loki:latest
    ports: ["3100:3100"]

  tempo:
    image: grafana/tempo:latest
    ports: ["4318:4318", "3200:3200"]

  # ---------- Services applicatifs ----------
  config-server:
    build: ./config-server
    ports: ["8888:8888"]

  discovery-server:
    build: ./discovery-server
    ports: ["8761:8761"]
    depends_on: [config-server]

  gateway:
    build: ./gateway
    ports: ["8080:8080"]
    depends_on: [discovery-server, keycloak]

  user-service:
    build: ./user-service
    depends_on: [postgres, discovery-server, config-server]

  product-service:
    build: ./product-service
    depends_on: [postgres, discovery-server, config-server, kafka]

  order-service:
    build: ./order-service
    depends_on: [postgres, discovery-server, config-server, kafka]

  paiement-service:
    build: ./paiement-service
    depends_on: [postgres, discovery-server, config-server, kafka]

  notification-service:
    build: ./notification-service
    depends_on: [postgres, discovery-server, config-server, kafka]

volumes:
  pgdata:
```

> **Ordre de démarrage réel conseillé en dev** : `postgres`, `kafka`, `keycloak` → `config-server` → `discovery-server` → `gateway` → les 5 services métier. En Docker Compose, `depends_on` ne garantit que l'ordre de *lancement* du conteneur, pas que l'appli interne soit *prête* : ajoutez des `healthcheck` (basés sur `/actuator/health`) pour un vrai ordonnancement.

**Pour la production** : migrer vers Kubernetes avec Helm charts (un chart par service), `ConfigMap`/`Secret` à la place du Config Server Git (ou garder le Config Server pointant vers un vrai repo Git distant), et un Ingress Controller à la place/en complément du Gateway.

---

## 15. Frontend Angular + OIDC

### 15.1 Librairie recommandée
`angular-oauth2-oidc` (légère, flexible) ou `keycloak-angular` (intégration Keycloak JS adapter plus directe). Les deux supportent Authorization Code + PKCE.

### 15.2 Configuration (`angular-oauth2-oidc`)
```typescript
export const authConfig: AuthConfig = {
  issuer: 'http://localhost:8180/realms/ecommerce-realm',
  redirectUri: window.location.origin + '/callback',
  clientId: 'angular-app',
  responseType: 'code',
  scope: 'openid profile email',
  showDebugInformation: true,
  useSilentRefresh: true,
};
```

### 15.3 Intercepteur HTTP (ajout automatique du token)
```typescript
@Injectable()
export class AuthInterceptor implements HttpInterceptor {
  constructor(private oauthService: OAuthService) {}

  intercept(req: HttpRequest<any>, next: HttpHandler) {
    const token = this.oauthService.getAccessToken();
    const authReq = token
      ? req.clone({ setHeaders: { Authorization: `Bearer ${token}` } })
      : req;
    return next.handle(authReq);
  }
}
```

Toutes les requêtes HTTP de l'app Angular passent par le **Gateway** (`http://localhost:8080/api/v1/...`), jamais directement vers un microservice.

---

## 16. Feuille de route pratique (roadmap)

Progression recommandée, du plus simple au plus avancé — chaque étape doit fonctionner avant de passer à la suivante :

**Phase 0 — Fondations infra**
1. Créer `config-server` (profil `native`), vérifier qu'il sert un fichier de config.
2. Créer `discovery-server`, vérifier le dashboard Eureka sur `:8761`.
3. Migrer `product-service` existant pour consommer Config Server + s'enregistrer à Eureka.

**Phase 1 — Deuxième service + Gateway**
4. Créer `user-service` (CRUD simple, sans sécurité pour l'instant).
5. Créer `gateway`, router vers `product-service` et `user-service` via Eureka (`lb://`).
6. Vérifier bout-en-bout : appel via le Gateway fonctionne.

**Phase 2 — Sécurité**
7. Lancer Keycloak (docker-compose), créer le realm, les clients, les rôles.
8. Sécuriser `gateway` en Resource Server OAuth2 ; sécuriser chaque microservice individuellement.
9. Adapter le frontend Angular pour le login OIDC + PKCE.

**Phase 3 — Asynchrone, Outbox, Saga**
10. Démarrer Kafka (docker-compose), créer les topics.
11. Créer `order-service` avec table `outbox_event` + `OutboxPublisher` (§10).
12. Créer `paiement-service`, le relier à `order-service` via Kafka (chorégraphie simple d'abord : `order.created` → `payment.succeeded/failed`).
13. Implémenter l'orchestrateur de Saga dans `order-service` (§11) avec machine à états + compensations.
14. Créer `notification-service`, consommateur Kafka simple (email simulé en log).

**Phase 4 — Résilience**
15. Ajouter Resilience4j sur les éventuels appels REST synchrones restants (ex : vérification stock avant paiement).
16. Tester manuellement les pannes (arrêter `product-service`, observer le Circuit Breaker s'ouvrir et le fallback se déclencher).

**Phase 5 — Observabilité**
17. Ajouter Actuator + Micrometer + OpenTelemetry sur tous les services.
18. Monter Prometheus + Grafana + Loki + Tempo, construire un dashboard de bout-en-bout.
19. Suivre une requête complète (création commande) à travers tous les services via son `traceId`.

**Phase 6 — Qualité & robustesse**
20. Tests d'intégration avec **Testcontainers** (PostgreSQL, Kafka réels en conteneur pour les tests).
21. Idempotence des consumers Kafka (table `processed_event`).
22. Gestion des timeouts de Saga (job de compensation automatique).

**Phase 7 — Déploiement**
23. CI (build + tests) via GitHub Actions pour chaque service.
24. (Optionnel, avancé) Migration vers Kubernetes + Helm.

---

## 17. Checklist finale & pièges courants

- [ ] Chaque service a **sa propre base** — jamais de FK/jointure cross-service en SQL.
- [ ] Aucun secret en clair dans `config-repo` — toujours via variables d'environnement ou chiffrement Config Server.
- [ ] Le Gateway est le **seul** point d'entrée public ; les microservices ne sont pas exposés directement hors du réseau Docker/K8s.
- [ ] Chaque microservice **revalide** le JWT (ne fait pas confiance au Gateway aveuglément).
- [ ] Toute écriture DB + événement métier passe par l'**Outbox**, jamais d'envoi Kafka direct dans la même méthode qu'un `@Transactional` DB.
- [ ] Les consumers Kafka sont **idempotents** (Kafka = at-least-once, les doublons arrivent).
- [ ] La Saga a un **timeout** et des **compensations** définies pour chaque étape qui peut échouer.
- [ ] `acks=all` + `enable.idempotence=true` côté producteur Kafka pour éviter pertes/doublons.
- [ ] Resilience4j configuré sur tout appel REST synchrone inter-services (pas sur Kafka).
- [ ] `traceId` propagé bout-en-bout (vérifié visuellement dans Tempo/Grafana).
- [ ] Logs en JSON structuré (pas de `System.out.println`).
- [ ] Health checks Docker Compose / K8s basés sur `/actuator/health`, pas juste "le conteneur tourne".

---

## 18. Gestion des secrets et des clés

### 18.1 Le principe directeur : défense en profondeur, appliquée aux secrets

Un secret (mot de passe DB, clé d'API, secret client OAuth2) ne doit jamais dépendre d'**un seul** mécanisme de protection — exactement le même principe qu'en §8.1-septies pour l'autorisation. Trois questions à se poser systématiquement pour chaque secret du système :

1. **Où vit-il au repos** (stocké sur disque / en Git) ? → doit être illisible sans une clé séparée.
2. **Comment transite-t-il** (réseau, variables d'environnement) ? → doit nécessiter une authentification pour être récupéré.
3. **Qui peut légitimement le lire**, et est-ce strictement nécessaire ? → principe du moindre privilège.

Ce projet pousse sa configuration — datasources, URLs internes — dans un **dépôt Git public** (`springmicroservicetemplate`) parce que `config-server` lit désormais sa configuration directement depuis GitHub (voir §5). Un dépôt public pour la configuration ne pose aucun problème *à condition que les vrais secrets n'y transitent jamais en clair* — c'est tout l'enjeu de cette section.

### 18.2 Chiffrement au repos : le chiffrement symétrique natif de Spring Cloud Config

Spring Cloud Config Server embarque un mécanisme de chiffrement/déchiffrement prêt à l'emploi : toute valeur préfixée `{cipher}` dans un fichier de config est automatiquement déchiffrée **côté serveur**, avant d'être renvoyée au client qui la demande — le client (chaque microservice) ne voit jamais le ciphertext, juste la valeur en clair une fois reçue sur le réseau interne.

```yaml
# config-repo/order-service.yml — ce qui est committé sur GitHub (public)
spring:
  datasource:
    password: '{cipher}f0180420659238fb372febad9286b3a8b951c7c7c8ba96f624ea3536ac2fd105'
```

La clé de chiffrement (`encrypt.key`, liée à la variable d'environnement `ENCRYPT_KEY`) ne vit **que** dans un fichier `.env` local, jamais committé (`.gitignore`). Sans cette clé, le ciphertext ci-dessus est mathématiquement inexploitable — c'est pour ça qu'on peut le committer dans un dépôt public sans risque, contrairement au mot de passe en clair qui s'y trouvait avant.

**Symétrique (notre choix) vs asymétrique — le compromis :**

| | Clé symétrique (`encrypt.key`, AES) | Paire de clés RSA |
|---|---|---|
| Simplicité | Une seule valeur à générer et distribuer | Génération de keystore, gestion de 2 clés |
| Qui peut chiffrer de nouvelles valeurs | Quiconque détient la clé (chiffrer = déchiffrer) | Quiconque a la clé **publique** peut chiffrer, mais seul le détenteur de la clé **privée** peut déchiffrer |
| Pertinent quand | Une seule équipe/un seul `config-server` gère tous les secrets (notre cas) | Plusieurs parties doivent pouvoir chiffrer sans jamais pouvoir déchiffrer (ex : CI externe qui pousse des secrets, sans accès en lecture) |

On a choisi le symétrique pour sa simplicité, cohérente avec l'échelle de ce projet — mais la vraie leçon d'ingénierie est de **savoir pourquoi** on pourrait vouloir basculer vers de l'asymétrique, pas juste suivre un tutoriel.

### 18.3 Chiffrement au repos ≠ protection en transit : pourquoi `config-server` doit *lui-même* être protégé

Un piège réel rencontré pendant le développement : chiffrer les mots de passe dans `config-repo/` ne sert à **rien** si n'importe qui peut interroger `config-server` sans s'authentifier — puisque le serveur déchiffre automatiquement avant de répondre, un accès non protégé au port 8888 revient exactement à publier les mots de passe en clair. Le chiffrement au repos protège contre *"quelqu'un lit le dépôt Git"* ; il ne protège absolument pas contre *"quelqu'un interroge le service qui détient la clé de déchiffrement"*.

C'est pourquoi `config-server` porte lui-même une couche de sécurité (`spring-boot-starter-security`, Basic Auth), indépendante de Keycloak/OAuth2 utilisé partout ailleurs — un choix volontairement plus simple car `config-server` n'a qu'une poignée de clients internes (les microservices eux-mêmes), pas d'utilisateurs humains :

```yaml
spring:
  security:
    user:
      name: ${CONFIG_SERVER_USER}
      password: ${CONFIG_SERVER_PASSWORD}
```

Seul `/actuator/health` reste public (nécessaire pour le healthcheck Docker) — tout le reste (les configurations, `/encrypt`, `/decrypt`) exige les identifiants. Chaque microservice les reçoit via `SPRING_CLOUD_CONFIG_USERNAME`/`PASSWORD`, injectés par Docker Compose depuis `.env`.

### 18.4 Secrets d'infrastructure vs secrets applicatifs : deux mécanismes, une seule source

Ce projet distingue deux catégories de secrets, livrées par deux mécanismes différents mais lues depuis la **même** source (`.env`) :

| Catégorie | Exemple | Mécanisme |
|---|---|---|
| Secret d'infrastructure (consommé par un conteneur tiers, pas par notre code Java) | Mot de passe admin Postgres, admin Keycloak, admin Grafana | Substitution de variables Docker Compose (`${POSTGRES_PASSWORD}`) |
| Secret applicatif (consommé par nos microservices via Spring) | Mot de passe de connexion JDBC | Chiffrement Spring Cloud Config (`{cipher}...`) dans `config-repo/` |

Les deux mécanismes protègent la même *valeur* réelle, mais à des endroits différents de la chaîne — c'est normal et attendu qu'un même mot de passe apparaisse sous deux formes différentes selon qui le consomme.

### 18.5 Ce qui définirait un dispositif "optimal" en production

Pour rester honnête sur les limites de ce qui est implémenté ici (pédagogique, pour une maquette Docker Compose) :

- **`.env` reste un fichier en clair sur la machine qui héberge `config-server`** — la clé de chiffrement elle-même n'est pas protégée par un second mécanisme. En production, elle viendrait d'un vrai gestionnaire de secrets (HashiCorp Vault, AWS Secrets Manager, Azure Key Vault), interrogé dynamiquement au démarrage plutôt que lu d'un fichier.
- **Pas de rotation des secrets** : chiffrer une valeur existante n'est pas la même chose que la faire tourner régulièrement. Une politique de rotation (changer le mot de passe DB périodiquement, invalider les anciens tokens) est un *process*, pas juste un mécanisme technique, et manque ici.
- **Pas d'audit trail** : qui a demandé quelle configuration, quand ? Un vrai vault journalise chaque accès ; notre Basic Auth ne le fait pas nativement.
- **Les identifiants de démonstration du realm Keycloak** (`admin123`, `client123`...) restent volontairement en clair dans `keycloak/ecommerce-realm-realm.json` — ce sont des données de démo pédagogiques, pas des secrets d'infrastructure, mais la distinction doit être faite consciemment avant de réutiliser ce repo tel quel.

---

## 19. Récapitulatif des technologies implémentées

> Cette section documente la stack **réellement construite et testée** (tous les services tournent en Docker Compose), par couche architecturale, avec le rôle précis de chaque brique.

### 18.1 Fondations applicatives

| Techno | Rôle |
|---|---|
| Java 21 / Spring Boot 4.2.1 | Runtime et framework de base des 9 modules. Gère l'auto-configuration, le serveur embarqué (Tomcat pour les services REST, Netty/WebFlux pour le Gateway), l'injection de dépendances. |
| Maven (multi-module, sans parenté réelle) | Chaque service est un artefact Maven indépendant ; le `pom.xml` racine ne fait qu'agréger les modules à construire, il n'est pas leur parent. |
| Lombok | Génère `getters/setters/builders/constructeurs` à la compilation — évite le boilerplate sur entités JPA et DTOs. |

### 18.2 Configuration centralisée

| Techno | Rôle |
|---|---|
| Spring Cloud Config Server | Sert tous les `.yml` de `config-repo/` via HTTP (profil `native`, pas de Git). Chaque service les récupère au démarrage (`spring.config.import: optional:configserver:`) au lieu de les embarquer dans le JAR. |
| Profils Spring `default` / `docker` | La même config centralisée s'adapte à l'environnement : en local les services visent `localhost`, en conteneur les noms de service Docker (`kafka`, `keycloak`, `postgres`, `tempo`...). |

### 18.3 Annuaire de services

| Techno | Rôle |
|---|---|
| Netflix Eureka (`discovery-server`) | Chaque service s'y enregistre au démarrage et retrouve les autres par leur nom logique (`lb://product-service`) sans IP en dur — indispensable quand les IP changent à chaque redémarrage de conteneur. |
| Spring Cloud LoadBalancer | Côté client (Gateway, `order-service`), résout le nom logique Eureka vers une instance réelle. |

### 18.4 Point d'entrée

| Techno | Rôle |
|---|---|
| Spring Cloud Gateway (WebFlux) | Seul point d'entrée public (port 8080). Route chaque chemin vers le bon service via Eureka et fait la première ligne d'authentification (valide le JWT, laisse passer uniquement `/actuator/**`). |

### 18.5 Sécurité

| Techno | Rôle |
|---|---|
| Keycloak 26.4 | IdP OAuth2/OIDC : realm `ecommerce-realm` importé automatiquement au démarrage depuis `keycloak/ecommerce-realm-realm.json` (clients `angular-app`/`gateway-service`, rôles `ADMIN`/`SELLER`/`CLIENT`). |
| Spring Security + OAuth2 Resource Server | Présent dans **chaque** service, Gateway inclus : valide la signature du JWT via les JWKS Keycloak et applique le RBAC — défense en profondeur même si le Gateway est contourné. |

### 18.6 Persistance

| Techno | Rôle |
|---|---|
| PostgreSQL 17 | Une instance, mais **une base par service** (`edb`, `user_db`, `order_db`, `paiement_db`, `notification_db`) — principe *database per service*. |
| Spring Data JPA / Hibernate | Mappe les entités vers les tables, génère le SQL, gère les transactions. |

### 18.7 Communication asynchrone (la saga)

| Techno | Rôle |
|---|---|
| Apache Kafka 3.8.0 (KRaft) | Bus d'événements découplant `order-service`, `paiement-service`, `notification-service`. Topics : `order.created`, `payment.succeeded`/`payment.failed`, `order.completed`/`order.cancelled`. |
| Pattern Outbox | Table `outbox_event` par service producteur : écriture métier + événement sauvegardés dans la **même transaction SQL** ; un `OutboxPublisher` planifié (toutes les 500 ms) les publie réellement sur Kafka. |
| Saga orchestrée (dans `order-service`) | `order-service` crée la commande, attend `payment.succeeded`/`payment.failed`, décide de l'état final (`CONFIRMED`/`CANCELLED`). |
| Kafka UI (kafbat) | Interface web pour inspecter topics, messages et consumer groups. |

### 18.8 Observabilité (les 3 piliers)

| Techno | Rôle |
|---|---|
| Micrometer | Instrumentation automatique (latence HTTP, JVM, pools de connexions) sans code manuel. |
| Prometheus | Scrape `/actuator/prometheus` sur les 6 services métier toutes les 10 s, stocke l'historique des métriques. |
| OpenTelemetry + Tempo | Un `traceId` unique propagé à travers Gateway → service → (Kafka) → autre service ; spans exportés en OTLP vers Tempo (visible jusqu'aux filtres de sécurité internes de chaque requête). |
| Logback (JSON) + Promtail + Loki | Logs structurés avec `traceId`/`spanId` injectés automatiquement (corrélation logs↔trace) ; Promtail lit les logs des conteneurs Docker et les pousse vers Loki. |
| Grafana | Tableau de bord unique interrogeant Prometheus/Loki/Tempo — d'un pic de latence jusqu'aux logs exacts du `traceId` concerné. |

### 18.9 Conteneurisation

| Techno | Rôle |
|---|---|
| Docker Compose | Orchestre 16 conteneurs (healthchecks, ordre de démarrage via `depends_on: condition: service_healthy`, réseau partagé `ecommerce-net`). |
| Dockerfiles multi-stage | Étage `maven` pour compiler, étage `eclipse-temurin-jre-alpine` pour exécuter — image finale légère sans outils de build. |

### 18.10 Pièges réels rencontrés (Spring Boot 4.x)

Spring Boot 4 a **modularisé** son autoconfiguration (héritage de la monolithique `spring-boot-autoconfigure`) en artefacts dédiés par fonctionnalité. Dépendre uniquement de la librairie "historique" ne suffit plus :

| Besoin | Dépendance insuffisante (Boot 2/3) | Dépendance correcte (Boot 4.2.1) |
|---|---|---|
| Consommer/produire Kafka | `org.springframework.kafka:spring-kafka` seul | + `org.springframework.boot:spring-boot-starter-kafka` |
| Exporter les traces OTLP | `micrometer-tracing-bridge-otel` + `opentelemetry-exporter-otlp` seuls | + `org.springframework.boot:spring-boot-micrometer-tracing-opentelemetry` |
| Propriété de l'endpoint OTLP | `management.otlp.tracing.endpoint` | `management.opentelemetry.tracing.export.otlp.endpoint` |

Sans le module dédié, Spring Boot ignore silencieusement les annotations (`@KafkaListener` ne démarre jamais, aucun span n'est exporté) — **sans aucune erreur ni log**. Autres pièges mono-broker/mono-instance à connaître :
- Kafka avec un seul broker : `offsets.topic.replication.factor` par défaut à 3 empêche `__consumer_offsets` de se créer → tout consumer group reste bloqué indéfiniment (le fetch direct sans groupe fonctionne, lui). Fixer à 1.
- Tempo lie son récepteur OTLP sur `127.0.0.1` par défaut si l'`endpoint` n'est pas précisé explicitement — injoignable depuis les autres conteneurs malgré un healthcheck vert. Forcer `0.0.0.0`.
- `KafkaTemplate`/`ProducerFactory` auto-configurés par Boot sont typés `<Object, Object>` : une injection stricte en `<String, String>` échoue au démarrage ("No qualifying bean") — il faut déclarer le bean soi-même.

---

## 20. Ressources

- Spring Cloud — documentation officielle : https://spring.io/projects/spring-cloud
- Resilience4j — documentation : https://resilience4j.readme.io
- Keycloak — documentation : https://www.keycloak.org/documentation
- Apache Kafka — documentation : https://kafka.apache.org/documentation
- Debezium (CDC avancé pour Outbox) : https://debezium.io
- Micrometer Tracing : https://docs.micrometer.io/tracing
- Pattern catalog (microservices.io, Chris Richardson) : référence pour Saga/Outbox/Database-per-service/CQRS
- OpenID Connect spec : https://openid.net/specs/openid-connect-core-1_0.html
- OAuth 2.0 Security Best Current Practice (dépréciation de l'Implicit Flow, PKCE obligatoire) : https://datatracker.ietf.org/doc/html/draft-ietf-oauth-security-topics
- Spring Cloud Config — chiffrement des propriétés : https://docs.spring.io/spring-cloud-config/reference/server/encryption-and-decryption.html
- HashiCorp Vault (gestion de secrets en production) : https://developer.hashicorp.com/vault
- Théorème CAP (Brewer) — synthèse de référence : https://www.ibm.com/topics/cap-theorem

---

*Document généré comme support de cours pratique pour le projet `pratiquespringbootangular`. À faire évoluer au fil de l'implémentation — chaque phase de la roadmap (§16) peut devenir une branche Git dédiée.*
