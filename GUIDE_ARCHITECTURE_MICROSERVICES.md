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
18. [Récapitulatif des technologies implémentées](#18-récapitulatif-des-technologies-implémentées)
19. [Ressources](#19-ressources)

---

## 1. Vue d'ensemble de l'architecture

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

## 18. Récapitulatif des technologies implémentées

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

## 19. Ressources

- Spring Cloud — documentation officielle : https://spring.io/projects/spring-cloud
- Resilience4j — documentation : https://resilience4j.readme.io
- Keycloak — documentation : https://www.keycloak.org/documentation
- Apache Kafka — documentation : https://kafka.apache.org/documentation
- Debezium (CDC avancé pour Outbox) : https://debezium.io
- Micrometer Tracing : https://docs.micrometer.io/tracing
- Pattern catalog (microservices.io, Chris Richardson) : référence pour Saga/Outbox/Database-per-service
- OpenID Connect spec : https://openid.net/specs/openid-connect-core-1_0.html

---

*Document généré comme support de cours pratique pour le projet `pratiquespringbootangular`. À faire évoluer au fil de l'implémentation — chaque phase de la roadmap (§16) peut devenir une branche Git dédiée.*
