import logging

from datacustomcode.function import Runtime
from datacustomcode.function.feature_types.agentforce_scorer import (
    AgentforceScorerV1Output,
    AgentforceScorerV1Request,
    AgentforceScorerV1Response,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def function(
    request: AgentforceScorerV1Request, runtime: Runtime
) -> AgentforceScorerV1Response:
    """Score a single Agentforce session.

    Args:
        request: AgentforceScorerV1Request with the session tracing detail view
        runtime: Runtime context (unused but required by contract)

    Returns:
        AgentforceScorerV1Response with one or more open-ended results
    """
    session = request.python_scorer_input
    messages = [message for run in session.runs for message in run.messages]
    logger.info(
        f"Scoring session {session.sessionState.sessionId}: "
        f"{len(session.runs)} runs, {len(messages)} messages"
    )

    # Replace with your scoring logic. Core sends roles upper-case ("USER").
    roles = [message.actorRole.casefold() for message in messages]
    customer_messages = roles.count("user")
    agent_messages = roles.count("agent")
    explanation = (
        f"{customer_messages} customer messages + {agent_messages} agent messages"
    )
    other_messages = len(messages) - customer_messages - agent_messages
    if other_messages:
        explanation += f" + {other_messages} other messages"

    return AgentforceScorerV1Response(
        outputs=[
            AgentforceScorerV1Output(
                label="message_count",
                value=str(len(messages)),
                isPassed=len(messages) > 0,
                explanation=explanation,
            )
        ]
    )
