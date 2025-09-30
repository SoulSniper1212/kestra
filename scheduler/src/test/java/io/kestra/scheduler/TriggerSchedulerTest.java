package io.kestra.scheduler;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.metrics.MetricRegistry;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.flows.FlowWithSource;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.triggers.Backfill;
import io.kestra.core.models.triggers.RecoverMissedSchedules;
import io.kestra.core.models.triggers.TriggerId;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.services.ConditionService;
import io.kestra.core.services.LogService;
import io.kestra.core.services.PluginDefaultService;
import io.kestra.plugin.core.trigger.Schedule;
import io.kestra.scheduler.internals.DefaultSchedulableTriggerFetcher;
import io.kestra.scheduler.internals.SchedulableEvaluator;
import io.kestra.scheduler.model.TriggerState;
import io.kestra.scheduler.pubsub.TriggerExecutionPublisher;
import io.kestra.scheduler.pubsub.TriggerWorkerJobPublisher;
import io.kestra.scheduler.stores.InMemoryFlowMetaStore;
import io.kestra.scheduler.stores.InMemoryTriggerStateStore;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

@KestraTest
class TriggerSchedulerTest {
    
    public static final Set<Integer> NODES_ASSIGNMENTS = Set.of(0);
    @Inject
    MetricRegistry metricRegistry;
    
    @Inject
    RunContextFactory runContextFactory;
    
    @Inject
    ConditionService conditionService;
    
    @Inject
    PluginDefaultService pluginDefaultService;
    
    @Inject
    SchedulableEvaluator schedulableEvaluator;
    
    @Inject
    LogService logService;
    
    @Inject
    TriggerWorkerJobPublisher triggerWorkerJobPublisher;
    
    private Clock initialSchedulerClock;
    private InMemoryTriggerStateStore triggerStateStore;
    private CollectorTriggerExecutionPublisher triggerExecutionPublisher;
    
    @BeforeEach
    void beforeEach() {
        ZonedDateTime roundedHour = ZonedDateTime.now().withMinute(0).withSecond(0).withNano(0);
        initialSchedulerClock = Clock.fixed(roundedHour.toInstant(), ZoneId.systemDefault());
        SchedulerClock.setClock(initialSchedulerClock);
        triggerStateStore = new InMemoryTriggerStateStore();
        triggerExecutionPublisher = new CollectorTriggerExecutionPublisher();
    }
    
    @Test
    void shouldCreateMissingTriggerStateOnStart() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris");
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        // endregion [GIVEN]
        
        // WHEN
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS); // vNode are 0-based
        
        // THEN
        TriggerState state = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(state).isNotNull();
        assertThat(state.getLocked()).isFalse();
        assertThat(state.getEvaluatedAt()).isNull();
    }
    
    @Test
    void shouldSucceedScheduleScheduleTriggerGivenValidTimeZone() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris");
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS); // vNode are 0-based
        // endregion [GIVEN]
        
        // WHEN
        SchedulerClock.offset(Duration.ofMinutes(15));
        scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        
        // THEN
        TriggerState state = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(state).isNotNull();
        
        assertThat(state.getLocked()).isTrue();
        assertThat(state.getEvaluatedAt()).isEqualTo(SchedulerClock.now());
        assertThat(state.getNextEvaluationDate()).isEqualTo(SchedulerClock.now().plusMinutes(15));
        
        // Check that an execution was created
        assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(1);
        
        Execution execution = triggerExecutionPublisher.executions.getFirst();
        assertThat(execution.getScheduleDate()).isEqualTo(SchedulerClock.now().toInstant());
        assertThat(execution.getTenantId()).isEqualTo(flow.getTenantId());
        assertThat(execution.getNamespace()).isEqualTo(flow.getNamespace());
        assertThat(execution.getFlowId()).isEqualTo(flow.getId());
    }
    
    @Test
    void shouldRecoverMissingScheduleGivenALL() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris", builder -> builder
            .recoverMissedSchedules(RecoverMissedSchedules.ALL)
            .build()
        );
        // Create an initial state with a prior evaluation date
        TriggerState initialState = TriggerState
            .of(Fixtures.triggerId(), List.of(), false, 0)
            .evaluatedAt(SchedulerClock.getClock(), SchedulerClock.now().minusMinutes(15))
            .updateForNextEvaluationDate(SchedulerClock.getClock(), SchedulerClock.now());
        triggerStateStore.save(initialState);
        
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        
        SchedulerClock.offset(Duration.ofMinutes(55)); // Move clock forward (4 missed scheduled)
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        // endregion [GIVEN]
        
        // [WHEN]
        // Simulate multiple 'onSchedule'
        IntStream.rangeClosed(0, 4).forEach(i -> {
            scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
            
            // Assertions on TriggerState
            TriggerState currentTriggerState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
            assertThat(currentTriggerState).isNotNull();
            
            // [1-4 Calls] onSchedule 
            if (i < 4) {
                assertThat(currentTriggerState.getLocked()).isTrue();
                assertThat(currentTriggerState.getUpdatedAt()).isEqualTo(SchedulerClock.now().toInstant());
                assertThat(currentTriggerState.getNextEvaluationDate()).isEqualTo(ZonedDateTime.ofInstant(initialSchedulerClock.instant().plus(Duration.ofMinutes(15L * (i + 1))), initialSchedulerClock.getZone()));
                
                // Check an execution was created
                assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(1);
                
                Execution execution = triggerExecutionPublisher.executions.getFirst();
                assertThat(execution.getScheduleDate()).isEqualTo(SchedulerClock.now().toInstant());
                assertThat(execution.getTenantId()).isEqualTo(flow.getTenantId());
                assertThat(execution.getNamespace()).isEqualTo(flow.getNamespace());
                assertThat(execution.getFlowId()).isEqualTo(flow.getId());
                
                // Simulate execution completed
                triggerStateStore.find(Fixtures.triggerId()).ifPresent(state -> {
                    TriggerState newState = state
                        .updateForExecutionState(SchedulerClock.getClock(), State.Type.SUCCESS)
                        .locked(SchedulerClock.getClock(), false);
                    triggerStateStore.save(newState);
                });
                
                triggerExecutionPublisher.executions.clear();
            }
            // [5 Call] onSchedule 
            else 
            {
                assertThat(currentTriggerState.getLocked()).isFalse();
                
                // Check no execution was created
                assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(0);
            }
            SchedulerClock.offset(Duration.ofSeconds(1));
        });
    }
    
    @Test
    void shouldRecoverMissingScheduleGivenLAST() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris", builder -> builder
            .recoverMissedSchedules(RecoverMissedSchedules.LAST)
            .build()
        );
        // Create an initial state with a prior evaluation date
        TriggerState initialState = TriggerState
            .of(Fixtures.triggerId(), List.of(), false, 0)
            .evaluatedAt(SchedulerClock.getClock(), SchedulerClock.now().minusMinutes(15))
            .updateForNextEvaluationDate(SchedulerClock.getClock(), SchedulerClock.now());
        triggerStateStore.save(initialState);
        
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        SchedulerClock.offset(Duration.ofMinutes(55)); // Move clock forward (4 missed scheduled)
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        // endregion [GIVEN]
        
        // [WHEN]
        final ZonedDateTime expectedNextEvaluationNDate = ZonedDateTime.now(Clock.offset(initialSchedulerClock, Duration.ofHours(1)));
        // Simulate multiple 'onSchedule'
        IntStream.rangeClosed(0, 1).forEach(i -> {
            scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
            
            // Assertions on TriggerState
            TriggerState currentTriggerState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
            assertThat(currentTriggerState).isNotNull();
            
            // [1st Call] onSchedule 
            if (i == 0) {
                assertThat(currentTriggerState.getLocked()).isTrue();
                assertThat(currentTriggerState.getEvaluatedAt()).isEqualTo(expectedNextEvaluationNDate.minusMinutes(15));
                assertThat(currentTriggerState.getUpdatedAt()).isEqualTo(SchedulerClock.now().toInstant());
                assertThat(expectedNextEvaluationNDate);
                
                // Assert NO Execution
                assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(1);
                
                Execution execution = triggerExecutionPublisher.executions.getFirst();
                assertThat(execution.getScheduleDate()).isEqualTo(SchedulerClock.now().toInstant());
                assertThat(execution.getTenantId()).isEqualTo(flow.getTenantId());
                assertThat(execution.getNamespace()).isEqualTo(flow.getNamespace());
                assertThat(execution.getFlowId()).isEqualTo(flow.getId());
                
                // Simulate execution completed
                triggerStateStore.find(Fixtures.triggerId()).ifPresent(state -> {
                    TriggerState newState = state
                        .updateForExecutionState(SchedulerClock.getClock(),State.Type.SUCCESS)
                        .locked(SchedulerClock.getClock(), false);
                    triggerStateStore.save(newState);
                });
                
                triggerExecutionPublisher.executions.clear();
            }
            // [2nd Call] onSchedule 
            else 
            {
                assertThat(currentTriggerState.getNextEvaluationDate()).isEqualTo(expectedNextEvaluationNDate);
                assertThat(currentTriggerState.getLocked()).isFalse();
                
                // Assert NO execution
                assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(0);
            }
            SchedulerClock.offset(Duration.ofSeconds(1));
        });
    }
    
    @Test
    void shouldRecoverMissingScheduleGivenNONE() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris", builder -> builder
            .recoverMissedSchedules(RecoverMissedSchedules.NONE)
            .build()
        );
        // Create an initial state with a prior evaluation date
        TriggerState initialState = TriggerState
            .of(Fixtures.triggerId(), List.of(), false, 0)
            .evaluatedAt(SchedulerClock.getClock(), SchedulerClock.now().minusMinutes(15))
            .updateForNextEvaluationDate(SchedulerClock.getClock(), SchedulerClock.now());
        triggerStateStore.save(initialState);
        
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        
        SchedulerClock.offset(Duration.ofMinutes(55)); // Move clock forward (4 missed scheduled)
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        // endregion [GIVEN]
        
        // [WHEN]

        scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        // endregion [WHEN]
        
        // [THEN]
        final ZonedDateTime expectedNextEvaluationNDate = ZonedDateTime.now(Clock.offset(initialSchedulerClock, Duration.ofHours(1)));
        // Assert TriggerState
        TriggerState currentTriggerState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(currentTriggerState).isNotNull();
        
        assertThat(currentTriggerState.getEvaluatedAt()).isEqualTo(initialState.getEvaluatedAt());
        assertThat(currentTriggerState.getNextEvaluationDate()).isEqualTo(expectedNextEvaluationNDate);
        assertThat(currentTriggerState.getLocked()).isFalse();
        
        // Assert NO execution
        assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(0);
        // endregion [THEN]
    }
    
    @Test
    void shouldNotScheduleScheduleTriggerWithDisabledTrue() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris");
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS); // vNode are 0-based
        // endregion [GIVEN]
        
        // WHEN
        TriggerState initialState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        triggerStateStore.save(initialState
            .locked(SchedulerClock.getClock(), false)
            .disabled(SchedulerClock.getClock(), true)
        );
        
        SchedulerClock.offset(Duration.ofMinutes(15));
        scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        
        // THEN
        TriggerState state = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(state).isNotNull();
        
        assertThat(state.getLocked()).isFalse();
        assertThat(state.getUpdatedAt()).isEqualTo(initialState.getUpdatedAt());
        
        // Check NO execution was created
        assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(0);
    }
    @Test
    void shouldScheduleScheduleTriggerWithBackfill() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Europe/Paris");
        
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        
        // Trigger an initial execution
        scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
        
        TriggerState triggerState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(triggerState).isNotNull();
        assertThat(triggerState.getNextEvaluationDate()).isEqualTo(SchedulerClock.now().plusMinutes(15));
        
        // endregion [GIVEN]
        
        // [WHEN]
        
        // Setup Backfill
        ZonedDateTime backfillStart = SchedulerClock.now().minus(Duration.ofHours(1));
        triggerStateStore.save(triggerState
            .locked(SchedulerClock.getClock(), false)
            .updateForNextEvaluationDate(SchedulerClock.getClock(), backfillStart)
            .updateForBackfill(SchedulerClock.getClock(), Backfill.builder().start(backfillStart).build())
        );
        
        // Simulate multiple 'onSchedule'
        IntStream.rangeClosed(0, 4).forEach(i -> {
            scheduler.onSchedule(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS);
            
            // Assertions on TriggerState
            TriggerState currentTriggerState = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
            assertThat(currentTriggerState).isNotNull();
            assertThat(currentTriggerState.getLocked()).isTrue();
            assertThat(currentTriggerState.getUpdatedAt()).isEqualTo(SchedulerClock.now().toInstant());
            assertThat(currentTriggerState.getNextEvaluationDate()).isEqualTo(backfillStart.plus(Duration.ofMinutes(15L * (i + 1))));
            
            // Check an execution was created
            assertThat(triggerExecutionPublisher.executions.size()).isEqualTo(1);
            
            Execution execution = triggerExecutionPublisher.executions.getFirst();
            assertThat(execution.getScheduleDate()).isEqualTo(SchedulerClock.now().toInstant());
            assertThat(execution.getTenantId()).isEqualTo(flow.getTenantId());
            assertThat(execution.getNamespace()).isEqualTo(flow.getNamespace());
            assertThat(execution.getFlowId()).isEqualTo(flow.getId());
            
            // Simulate execution completed
            triggerStateStore.find(Fixtures.triggerId()).ifPresent(state -> {
                TriggerState newState = state
                    .updateForExecutionState(SchedulerClock.getClock(),State.Type.SUCCESS)
                    .locked(SchedulerClock.getClock(), false);
                triggerStateStore.save(newState);
            });
            
            triggerExecutionPublisher.executions.clear();
            
            // [1-4 Calls] onSchedule 
            if (i < 4) {
                assertThat(currentTriggerState.getBackfill()).isNotNull();
            }
            // [5 Call] onSchedule 
            else
            {
                assertThat(currentTriggerState.getBackfill()).isNull();
            }
            SchedulerClock.offset(Duration.ofSeconds(1));
        });
        
        // endregion [WHEN]
    }
    
    @Test
    void shouldFailInitMissingScheduleTriggerGivenInvalidTimeZone() {
        // region [GIVEN]
        FlowWithSource flow = Fixtures.flowWithSchedulePT15M("Asia/Delhi");
        TriggerScheduler scheduler = newTriggerScheduler(List.of(flow));
        // endregion [GIVEN]
        
        // WHEN
        scheduler.onStart(SchedulerClock.getClock(), SchedulerClock.now().toInstant(), NODES_ASSIGNMENTS); // vNode are 0-based
        
        // THEN
        TriggerState state = triggerStateStore.find(Fixtures.triggerId()).orElse(null);
        assertThat(state).isNull();
    }

    TriggerScheduler newTriggerScheduler(List<FlowWithSource> flows) {
        InMemoryFlowMetaStore flowMetaStore = new InMemoryFlowMetaStore(1, flows);
        return new TriggerScheduler(
            triggerStateStore,
            flowMetaStore,
            metricRegistry,
            runContextFactory,
            conditionService,
            pluginDefaultService,
            schedulableEvaluator,
            logService,
            new DefaultSchedulableTriggerFetcher(runContextFactory,logService, triggerStateStore, flowMetaStore, pluginDefaultService),
            triggerWorkerJobPublisher,
            triggerExecutionPublisher,
            new SchedulerConfiguration(1, Duration.ZERO, 100)
        );
    }
    
    static class CollectorTriggerExecutionPublisher implements TriggerExecutionPublisher {
        
        List<Execution> executions = new ArrayList<>();
        
        @Override
        public void send(Execution execution) {
            this.executions.add(execution);
        }
    }
    
    public interface Fixtures {
        
        String TEST_TENANT = "tenant";
        String TEST_NAMESPACE = "io.kestra.unittest";
        String TEST_FLOW_ID = "test";
        
        static TriggerId triggerId() {
            return TriggerId.of(TEST_TENANT, TEST_NAMESPACE, TEST_FLOW_ID, "schedule");
        }
        
        static FlowWithSource flowWithSchedulePT15M(String timeZone) {
            return flowWithSchedulePT15M(timeZone, Schedule.ScheduleBuilder::build);
        }
        
        static FlowWithSource flowWithSchedulePT15M(String timeZone, Function<Schedule.ScheduleBuilder<?, ?>, Schedule> builder) {
            
            Schedule.ScheduleBuilder<?, ?> schedule = Schedule.builder()
                .id("schedule")
                .type("io.kestra.plugin.core.trigger.Schedule")
                .cron("*/15 * * * *")
                .timezone(timeZone);
            
            return FlowWithSource.builder()
                .tenantId(TEST_TENANT)
                .id(TEST_FLOW_ID)
                .namespace(TEST_NAMESPACE)
                .triggers(List.of(builder.apply(schedule)))
                .build();
        }
    }
}