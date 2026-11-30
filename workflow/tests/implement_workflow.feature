Feature: Implement workflow

  Scenario: Entry tool starts the implement workflow
    Given a running programming workflow
    When the agent invokes the implement entry tool with cwd and task
    Then an implement workflow starts
    And its prompt contains the cwd and the task

  Scenario: Invalid entry parameters are rejected
    Given a running programming workflow
    When the agent invokes the implement entry tool with a blank task
    Then no transition happens
    And the failure is reported

  Scenario: Several implements can be in flight at once
    Given a running programming workflow
    When the agent invokes the implement entry tool twice
    Then two implement workflows are in flight
    And the programming workflow is still running

  Scenario: Workflow definition owns the contract
    Given a running programming workflow
    When the agent invokes the implement entry tool with cwd and task
    Then the implement definition declares its identity, tool names, and tools

  Scenario: A successful summary completes the workflow
    Given a running implement workflow
    When implement_summary succeeds
    Then the workflow is complete
    And the completion reason names the tool

  Scenario: A failed summary keeps the workflow active
    Given a running implement workflow
    When implement_summary fails
    Then the workflow remains active

  Scenario: The abort tool keeps the workflow active in the runner's terms
    Given a running implement workflow
    When implement_abort succeeds
    Then the workflow remains active
