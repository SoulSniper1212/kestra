package io.kestra.scheduler;

import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.flows.FlowId;
import io.kestra.core.models.flows.FlowWithSource;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.models.triggers.Backfill;
import io.kestra.core.models.triggers.PollingTriggerInterface;
import io.kestra.core.models.triggers.TriggerId;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.services.ConditionService;
import io.kestra.core.services.LogService;
import io.kestra.scheduler.events.CreateBackfillTrigger;
import io.kestra.scheduler.events.ResetTrigger;
import io.kestra.scheduler.events.TriggerCompleted;
import io.kestra.scheduler.events.TriggerCreated;
import io.kestra.scheduler.events.TriggerDeleted;
import io.kestra.scheduler.events.TriggerEvent;
import io.kestra.scheduler.events.TriggerExecuted;
import io.kestra.scheduler.events.TriggerUpdated;
import io.kestra.scheduler.internals.NextEvaluationDate;
import io.kestra.scheduler.model.TriggerState;
import io.kestra.scheduler.pubsub.DefaultTriggerExecutionPublisher;
import io.kestra.scheduler.stores.DefaultFlowMetaStore;
import io.kestra.scheduler.stores.TriggerStateStore;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

import java.time.Clock;
import java.time.ZonedDateTime;
import java.util.Optional;

/**
 * A service for handling {@link TriggerEvent}.
 */
@Singleton
public class TriggerEventHandler {
    
    private static final Logger LOG = LoggerFactory.getLogger(TriggerEventHandler.class);
    
    private final TriggerStateStore triggerStateStore;
    private final DefaultFlowMetaStore flowStateStore;
    private final DefaultTriggerExecutionPublisher triggerExecutionPublisher;
    private final LogService logService;
    private final RunContextFactory runContextFactory;
    private final ConditionService conditionService;
    
    @Inject
    public TriggerEventHandler(TriggerStateStore triggerStateStore,
                               DefaultFlowMetaStore flowStateStore,
                               DefaultTriggerExecutionPublisher triggerExecutionPublisher,
                               RunContextFactory runContextFactory,
                               ConditionService conditionService,
                               LogService logService) {
        this.triggerStateStore = triggerStateStore;
        this.flowStateStore = flowStateStore;
        this.triggerExecutionPublisher = triggerExecutionPublisher;
        this.logService = logService;
        this.conditionService = conditionService;
        this.runContextFactory = runContextFactory;
    }
    
    /**
     * Handles the given {@link TriggerEvent}.
     * 
     * @param clock the scheduler clock.
     * @param vNode the trigger vnode.
     * @param event the trigger event.
     */
    public void handle(Clock clock, Integer vNode, TriggerEvent event) {
        LOG.info("Received trigger event: {}", event);
        switch (event) {
            case TriggerCreated triggerCreated -> onTriggerCreated(triggerCreated, vNode);
            case TriggerDeleted triggerDeleted -> onTriggerDeleted(triggerDeleted);
            case TriggerUpdated triggerUpdated -> onTriggerUpdated(clock, triggerUpdated);
            case CreateBackfillTrigger backfillTrigger -> onBackfill(clock, backfillTrigger);
            case ResetTrigger triggerReset -> onResetTrigger(clock, triggerReset);
            case TriggerCompleted triggerCompleted -> onTriggerCompleted(clock, triggerCompleted);
            case TriggerExecuted triggerExecuted -> onTriggerExecuted(clock, triggerExecuted);
            default -> throw new IllegalStateException("Unexpected value: " + event);
        }
    }
    
    /**
     * Handler method for {@link CreateBackfillTrigger}.
     *
     * @param event the event.
     */
    void onBackfill(Clock clock, CreateBackfillTrigger event) {
        TriggerState state = getTriggerStateOrNull(event.id());
        if (state == null) {
            return;
        }
        
        state = state
            .updateForBackfill(clock, Backfill
                .builder()
                .start(event.backfill().start())
                .end(event.backfill().end())
                .inputs(event.backfill().inputs())
                .labels(event.backfill().labels())
                .build()
            );
        

        FlowWithSource flow = flowStateStore.find(FlowId.of(event.id())).orElse(null);
        if (flow == null) {
            logService.logTrigger(event.id(), Level.WARN, "Flow not found");
            return;
        }
        
        AbstractTrigger trigger = flow.getTriggers().stream()
            .filter(it -> it.getId().equals(event.id().getTriggerId()))
            .findFirst().orElse(null);
        
        if (trigger == null) {
            logService.logTrigger(event.id(), Level.WARN, "Trigger not found");
            return;
        }
        RunContext runContext = runContextFactory.of(flow, trigger);
        ConditionContext conditionContext = conditionService.conditionContext(runContext, flow, null);
        
        if (trigger instanceof PollingTriggerInterface pollingTriggerInterface) {
            ZonedDateTime nextEvaluationDate = pollingTriggerInterface.nextEvaluationDate(conditionContext, Optional.of(state.context()));
            state.updateForNextEvaluationDate(clock, nextEvaluationDate);
        }
        
        triggerStateStore.save(state);
    }
    
    /**
     * Handler method for {@link TriggerCompleted}.
     *
     * @param event the event.
     */
    void onTriggerCompleted(Clock clock, TriggerCompleted event) {
        TriggerState state = getTriggerStateOrNull(event.id());
        if (state == null) {
            return;
        }
        
        state = state
            .locked(clock, false)
            .updateForExecutionState(clock, event.executionState());
        triggerStateStore.save(state);
    }
    
    /**
     * Handler method for {@link TriggerExecuted}.
     *
     * @param event the event.
     */
    void onTriggerExecuted(Clock clock, TriggerExecuted event) {
        TriggerState state = getTriggerStateOrNull(event.id());
        if (state == null) {
            return;
        }
        
        FlowWithSource flow = flowStateStore.find(FlowId.of(event.id())).orElse(null);
        if (flow == null) {
            logService.logTrigger(event.id(), Level.WARN, "Flow not found");
            return;
        }
        
        Optional<AbstractTrigger> trigger = flow.getTriggers().stream()
            .filter(it -> it.getId().equals(event.id().getTriggerId()))
            .findFirst();
        
        TriggerState newState = state;
        if (trigger.isPresent()) {
            newState = state
                .updateForNextEvaluationDate(clock, NextEvaluationDate.get(clock, trigger.get()));
        }
        
        if (event.execution() != null) {
            newState.updateForExecution(clock, event.execution());
        }
        
        triggerStateStore.save(newState);
        
        if (event.execution() != null) {
            Execution execution = event.execution().withTenantId(state.getTenantId());
            triggerExecutionPublisher.send(execution);
        }
    }
    
    /**
     * Handler method for {@link ResetTrigger}.
     *
     * @param event the event.
     */
    void onResetTrigger(Clock clock, ResetTrigger event) {
        TriggerState state = getTriggerStateOrNull(event.id());
        if (state == null) {
            return;
        }
        triggerStateStore.save(state.reset(clock));
    }
    /**
     * Handler method for {@link TriggerUpdated}.
     *
     * @param event the event.
     */
    void onTriggerUpdated(Clock clock, TriggerUpdated event) {
        TriggerState state = getTriggerStateOrNull(event.id());
        if (state == null) {
            return;
        }
        
        FlowId flowId = FlowId.of(event.id().getTenantId(), event.id().getNamespace(), event.id().getFlowId(), event.revision());
        FlowWithSource flowWithSource = flowStateStore.find(flowId).orElseThrow();
        
        Optional<AbstractTrigger> trigger = flowWithSource.getTriggers().stream()
            .filter(it -> it.getId().equals(event.id().getTriggerId()))
            .findFirst();
        
        if (trigger.isPresent()) {
            triggerStateStore.save(state.update(clock, trigger.get()));
        } else {
            logService.logTrigger(event.id(), Level.WARN, "Trigger not found");
        }
    }
    
    /**
     * Handler method for {@link TriggerDeleted}.
     *
     * @param event the event.
     */
    void onTriggerDeleted(TriggerDeleted event) {
        triggerStateStore.delete(event.id());
    }
    
    /**
     * Handler method for {@link TriggerCreated}.
     *
     * @param event the event.
     */
    void onTriggerCreated(TriggerCreated event, Integer vNode) {
        TriggerState newState = TriggerState.of(event.id(), event.stopAfter(), event.disabled(), vNode);
        triggerStateStore.save(newState);
    }
    
    private TriggerState getTriggerStateOrNull(TriggerId event) {
        TriggerState state = triggerStateStore.find(event).orElse(null);
        if (state == null) {
            logService.logTrigger(event, Level.WARN, "Cannot process event. Cause: Trigger state not found.");
        }
        return state;
    }
}
