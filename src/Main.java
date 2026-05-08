import java.util.LinkedList;
import java.util.Queue;
import java.util.Random;
import java.util.Scanner;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.ReentrantLock;

public class Main {
    static Queue<Integer> storage = new LinkedList<>();

    static Semaphore emptySlots;
    static Semaphore fullSlots;

    static ReentrantLock storageLock = new ReentrantLock();

    static CountDownLatch finished = new CountDownLatch(1);

    static int producersCount;
    static int consumersCount;
    static int storageCapacity;
    static int totalProducts;

    static AtomicInteger producedCount = new AtomicInteger(0);
    static AtomicInteger consumedCount = new AtomicInteger(0);
    static AtomicInteger activeProducers = new AtomicInteger(0);

    static Random random = new Random();
    static ReentrantLock randomLock = new ReentrantLock();

    public static void main(String[] args) throws InterruptedException {
        Scanner scanner = new Scanner(System.in);

        System.out.print("Кількість виробників: ");
        producersCount = scanner.nextInt();

        System.out.print("Кількість споживачів: ");
        consumersCount = scanner.nextInt();

        System.out.print("Місткість сховища: ");
        storageCapacity = scanner.nextInt();

        System.out.print("Загальна кількість продукції: ");
        totalProducts = scanner.nextInt();

        emptySlots = new Semaphore(storageCapacity);
        fullSlots = new Semaphore(0);

        activeProducers.set(producersCount);

        for (int i = 1; i <= producersCount; i++) {
            int id = i;
            Thread producer = new Thread(() -> producer(id));
            producer.start();
        }

        for (int i = 1; i <= consumersCount; i++) {
            int id = i;
            Thread consumer = new Thread(() -> consumer(id));
            consumer.start();
        }

        finished.await();

        System.out.println();
        System.out.println("Роботу програми завершено.");
        System.out.println("Вироблено продукції: " + producedCount.get());
        System.out.println("Спожито продукції: " + consumedCount.get());
    }

    static void producer(int id) {
        while (true) {
            int productNumber = producedCount.incrementAndGet();

            if (productNumber > totalProducts) {
                producedCount.decrementAndGet();
                break;
            }

            try {
                emptySlots.acquire();

                storageLock.lock();
                storage.add(productNumber);
                System.out.println("Виробник " + id + " виробив продукцію " + productNumber + ". У сховищі: " + storage.size());
                storageLock.unlock();

                fullSlots.release();

                Thread.sleep(getRandomDelay());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        if (activeProducers.decrementAndGet() == 0) {
            for (int i = 0; i < consumersCount; i++) {
                fullSlots.release();
            }
        }
    }

    static void consumer(int id) {
        while (true) {
            try {
                fullSlots.acquire();

                storageLock.lock();

                if (storage.isEmpty()) {
                    storageLock.unlock();

                    if (activeProducers.get() == 0) {
                        break;
                    }

                    continue;
                }

                int product = storage.remove();
                int currentConsumed = consumedCount.incrementAndGet();

                System.out.println("Споживач " + id + " спожив продукцію " + product + ". У сховищі: " + storage.size());

                storageLock.unlock();

                emptySlots.release();

                if (currentConsumed >= totalProducts) {
                    finished.countDown();
                    break;
                }

                Thread.sleep(getRandomDelay());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        if (consumedCount.get() >= totalProducts) {
            finished.countDown();
        }
    }

    static int getRandomDelay() {
        randomLock.lock();
        int delay = random.nextInt(400) + 100;
        randomLock.unlock();
        return delay;
    }
}