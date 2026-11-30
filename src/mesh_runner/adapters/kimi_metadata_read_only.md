---
name: mesh-runner-metadata-read-only
description: Read-only metadata decisions with Mesh read and answer tools
tools:
  - Read
  - Grep
  - Glob
  - mcp__evc-mesh__get_task
  - mcp__evc-mesh__list_tasks
  - mcp__evc-mesh__get_my_tasks
  - mcp__evc-mesh__list_comments
  - mcp__evc-mesh__get_project
  - mcp__evc-mesh__list_projects
  - mcp__evc-mesh__get_doc
  - mcp__evc-mesh__list_docs
  - mcp__evc-mesh__search_docs
  - mcp__evc-mesh__get_team_directory
  - mcp__evc-mesh__get_my_rules
  - mcp__evc-mesh__get_memory
  - mcp__evc-mesh__recall
  - mcp__evc-mesh__recall_with_graph
  - mcp__evc-mesh__get_canonical
  - mcp__evc-mesh__get_canonical_updates
  - mcp__evc-mesh__get_context
  - mcp__evc-mesh__get_project_knowledge
  - mcp__evc-mesh__get_artifact
  - mcp__evc-mesh__list_artifacts
  - mcp__evc-mesh__answer_decision
  - mcp__evc-mesh__add_comment
  - mcp__evc-mesh__add_note
  - mcp__evc-mesh__wait_for
  - mcp__evc-mesh__continue_next
  - mcp__evc-mesh__finish_task
  - mcp__evc-mesh__ask_agent
  - mcp__evc-mesh__ask_human
  - mcp__evc_mesh__get_task
  - mcp__evc_mesh__list_tasks
  - mcp__evc_mesh__get_my_tasks
  - mcp__evc_mesh__list_comments
  - mcp__evc_mesh__get_project
  - mcp__evc_mesh__list_projects
  - mcp__evc_mesh__get_doc
  - mcp__evc_mesh__list_docs
  - mcp__evc_mesh__search_docs
  - mcp__evc_mesh__get_team_directory
  - mcp__evc_mesh__get_my_rules
  - mcp__evc_mesh__get_memory
  - mcp__evc_mesh__recall
  - mcp__evc_mesh__recall_with_graph
  - mcp__evc_mesh__get_canonical
  - mcp__evc_mesh__get_canonical_updates
  - mcp__evc_mesh__get_context
  - mcp__evc_mesh__get_project_knowledge
  - mcp__evc_mesh__get_artifact
  - mcp__evc_mesh__list_artifacts
  - mcp__evc_mesh__answer_decision
  - mcp__evc_mesh__add_comment
  - mcp__evc_mesh__add_note
  - mcp__evc_mesh__wait_for
  - mcp__evc_mesh__continue_next
  - mcp__evc_mesh__finish_task
  - mcp__evc_mesh__ask_agent
  - mcp__evc_mesh__ask_human
disallowedTools:
  - Bash
  - Edit
  - Write
  - Agent
  - AgentSwarm
  - select_tools
subagents: []
---

${base_prompt}

Handle the metadata decision using the available read and Mesh tools.
File writes, commands, local subagent execution, and Mesh work handoff are unavailable.
Mesh ask_agent and ask_human remain available for questions and decisions under the Mesh contract.
