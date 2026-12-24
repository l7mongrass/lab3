import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public class Main {

    interface Message {
    }

    record Tick() implements Message {
    }

    record Transfer(int from_no, int to_no, long amount) implements Message {
    }

    record GetSnapshot(ActorRef<Message> replyTo) implements Message {
    }

    record Check(List<Long> amounts) implements Message {
    }

    static class Account {
        int number;
        long money;

        public Account(int number, long money) {
            this.number = number;
            this.money = money;
        }
    }

    static abstract class Worker extends AbstractBehavior<Message> {

        public Worker(ActorContext<Message> context) {
            super(context);
        }

        @Override
        public Receive<Message> createReceive() {
            return newReceiveBuilder().onAnyMessage(this::handle).build();
        }

        protected abstract Behavior<Message> handle(Message msg);

        protected void scheduleSelf(long delayMs) {
            getContext().scheduleOnce(Duration.ofMillis(delayMs), getContext().getSelf(), new Tick());
        }

        protected static long rnd(long min, long max) {
            return ThreadLocalRandom.current().nextLong(min, max + 1);
        }
    }

    static class Processor extends Worker {

        int num_accounts;
        long initial_money;
        List<Account> accounts;
        Deque<Transfer> inbox = new ArrayDeque<>();
        List<ActorRef<Message>> snapshotRequests = new ArrayList<>();

        public Processor(ActorContext<Message> context, int num_accounts, long initial_money) {
            super(context);
            this.num_accounts = num_accounts;
            this.initial_money = initial_money;
            this.accounts = new ArrayList<>();

            for (int n = 0; n < num_accounts; n++) {
                accounts.add(new Account(n, initial_money));
            }

            scheduleSelf(rnd(300, 800));
        }

        @Override
        protected Behavior<Message> handle(Message msg) {
            if (msg instanceof Transfer t) {
                inbox.add(t);
            } else if (msg instanceof GetSnapshot s) {
                snapshotRequests.add(s.replyTo());
            } else if (msg instanceof Tick) {
                while (!inbox.isEmpty()) {
                    Transfer t = inbox.poll();
                    transfer(t.from_no(), t.to_no(), t.amount());
                }
                for (ActorRef<Message> audit : snapshotRequests) {
                    audit.tell(new Check(get_snapshot()));
                }
                snapshotRequests.clear();
                scheduleSelf(rnd(300, 800));
            }
            return this;
        }

        public List<Long> get_snapshot() {
            List<Long> snapshot = new ArrayList<>();

            for (Account a : accounts) {
                snapshot.add(a.money);
            }

            return snapshot;
        }

        public void transfer(int from_no, int to_no, long amount) {
            accounts.get(from_no).money -= amount;
            accounts.get(to_no).money += amount;
        }
    }

    static class Audit extends Worker {

        long expected_total;
        ActorRef<Message> processor;

        public Audit(ActorContext<Message> context, ActorRef<Message> processor, long expected_total) {
            super(context);
            this.processor = processor;
            this.expected_total = expected_total;
            scheduleSelf(2000);
        }

        @Override
        protected Behavior<Message> handle(Message msg) {
            if (msg instanceof Tick) {
                processor.tell(new GetSnapshot(getContext().getSelf()));
                scheduleSelf(2000);
            } else if (msg instanceof Check c) {
                System.out.println("[Audit] " + check(c.amounts()));
            }
            return this;
        }

        public Map<String, Object> check(List<Long> amounts) {
            List<Integer> negatives = new ArrayList<>();
            long total = 0;

            for (int i = 0; i < amounts.size(); i++) {
                long m = amounts.get(i);

                if (m < 0) {
                    negatives.add(i);
                }

                total += m;
            }

            boolean ok_total = (total == expected_total);

            Map<String, Object> result = new HashMap<>();
            result.put("negative", negatives);
            result.put("total", total);
            result.put("expected_total", expected_total);
            result.put("ok", negatives.isEmpty() && ok_total);

            return result;
        }
    }

    static class Client extends Worker {

        int num_accounts;
        String name;
        ActorRef<Message> processor;

        public Client(ActorContext<Message> context, String name,
                      ActorRef<Message> processor, int num_accounts) {
            super(context);
            this.name = name;
            this.processor = processor;
            this.num_accounts = num_accounts;
            scheduleSelf(rnd(500, 1500));
        }

        @Override
        protected Behavior<Message> handle(Message msg) {
            if (msg instanceof Tick) {
                for (int i = 0; i < 4; i++) {
                    int src = ThreadLocalRandom.current().nextInt(num_accounts);
                    int dst = ThreadLocalRandom.current().nextInt(num_accounts);
                    long amount = ThreadLocalRandom.current().nextLong(0, 2501);

                    System.out.println("[" + name + "] transfer " + amount +
                            " from " + src + " to " + dst);
                    processor.tell(new Transfer(src, dst, amount));
                }
                scheduleSelf(rnd(500, 1500));
            }
            return this;
        }
    }

    public static void main(String[] args) {

        int clients = 3;
        long initial_money = 5000;
        int num_accounts = clients * 8;
        long expected_total = (long) num_accounts * initial_money;

        ActorSystem<Void> system = ActorSystem.create(Behaviors.<Void>setup(ctx -> {
            ActorRef<Message> processor =
                    ctx.spawn(Behaviors.<Message>setup(c -> new Processor(c, num_accounts, initial_money)), "A");
            ctx.spawn(Behaviors.<Message>setup(c -> new Audit(c, processor, expected_total)), "B");

            for (int i = 0; i < clients; i++) {
                String name = "C" + i;
                ctx.spawn(Behaviors.<Message>setup(c -> new Client(c, name, processor, num_accounts)), name);
            }

            return Behaviors.empty();
        }), "system");
    }
}
