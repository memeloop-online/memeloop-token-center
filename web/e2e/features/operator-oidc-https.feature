@oidc-https
Feature: Operator session through the real HTTPS OIDC protocol
  Scenario: Explicit login reaches the scoped account page and logout revokes the session
    Given the real HTTPS operator root is anonymous
    When the operator explicitly signs in through the synthetic HTTPS identity provider
    Then the canonical operator links survive legacy migration, reload, and browser history
    And the existing scoped accounts remain authorized after reloading
    And the operator refreshes the synthetic managed account through its existing button
    And signing out revokes the same browser session
