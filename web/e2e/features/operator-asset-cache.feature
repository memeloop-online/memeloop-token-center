Feature: Operator asset caching

  Scenario: Ordinary operator navigations reuse fingerprinted Vite assets
    Then the operator document stays fresh while Chromium reuses fingerprinted assets
