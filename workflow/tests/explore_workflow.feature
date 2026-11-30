Feature: Explore workflow

  Scenario: Entry tool starts the explore workflow
    Given a running programming workflow
    When the agent invokes the explore entry tool with cwd and question
    Then an explore workflow starts
    And its prompt contains the cwd and the question

  Scenario: Invalid entry parameters are rejected
    Given a running programming workflow
    When the agent invokes the explore entry tool with a blank question
    Then no transition happens
    And the failure is reported

  Scenario: Several explores can be in flight at once
    Given a running programming workflow
    When the agent invokes the explore entry tool twice
    Then two explore workflows are in flight
    And the programming workflow is still running

  Scenario: Workflow definition owns the contract
    Given a running programming workflow
    When the agent invokes the explore entry tool with cwd and question
    Then the explore definition declares its identity, tool names, and tools

  Scenario: A successful summary completes the workflow
    Given a running explore workflow
    When explore_summary succeeds
    Then the workflow is complete
    And the completion reason names the tool

  Scenario: A failed summary keeps the workflow active
    Given a running explore workflow
    When explore_summary fails
    Then the workflow remains active

  Scenario: Other tools keep the workflow active
    Given a running explore workflow
    When explore_abort succeeds
    Then the workflow remains active
