#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>

#define BUFFER_SIZE 5
#define TOTAL_ITEMS 10

/* Paylasilan tampon bellek ve kuyruk indisleri */
int buffer[BUFFER_SIZE];
int in = 0;
int out = 0;

int produced_count = 0;
int consumed_count = 0;

/* Senkronizasyon araclari */
pthread_mutex_t buffer_mutex;
sem_t empty_slots;
sem_t full_slots;

/* Tamponun mevcut icerigini ekrana yazdirir.
   Cagri, mutex kilitliyken yapilmalidir. */
void print_buffer(void) {
    printf("Buffer: [");
    for (int i = 0; i < BUFFER_SIZE; i++) {
        if (buffer[i] == 0) {
            printf(" - ");
        } else {
            printf(" %2d ", buffer[i]);
        }
    }
    printf("]\n");
}

/* Uretici thread: urunleri tampon bellege ekler. */
void *producer(void *arg) {
    (void)arg;

    for (int item = 1; item <= TOTAL_ITEMS; item++) {
        /* Bos yer yoksa bekle. */
        sem_wait(&empty_slots);

        /* Ortak tampon bellege guvenli erisim. */
        pthread_mutex_lock(&buffer_mutex);

        buffer[in] = item;
        in = (in + 1) % BUFFER_SIZE;
        produced_count++;

        printf("Uretici -> Urun %d eklendi. ", item);
        print_buffer();

        pthread_mutex_unlock(&buffer_mutex);

        /* Bir dolu yer olustugunu tuketiciye bildir. */
        sem_post(&full_slots);

        nanosleep(&(struct timespec){.tv_sec = 0, .tv_nsec = 150000000L}, NULL);
    }

    return NULL;
}

/* Tuketici thread: tampon bellekten urun alir. */
void *consumer(void *arg) {
    (void)arg;

    for (int i = 0; i < TOTAL_ITEMS; i++) {
        /* Tamponda urun yoksa bekle. */
        sem_wait(&full_slots);

        pthread_mutex_lock(&buffer_mutex);

        int item = buffer[out];
        buffer[out] = 0;
        out = (out + 1) % BUFFER_SIZE;
        consumed_count++;

        printf("Tuketici -> Urun %d alindi. ", item);
        print_buffer();

        pthread_mutex_unlock(&buffer_mutex);

        /* Bir bos yer olustugunu ureticiye bildir. */
        sem_post(&empty_slots);

        nanosleep(&(struct timespec){.tv_sec = 0, .tv_nsec = 300000000L}, NULL);
    }

    return NULL;
}

int main(void) {
    pthread_t producer_thread;
    pthread_t consumer_thread;

    /* Baslangicta tampon bos: 5 bos yer, 0 dolu yer. */
    for (int i = 0; i < BUFFER_SIZE; i++) {
        buffer[i] = 0;
    }

    if (pthread_mutex_init(&buffer_mutex, NULL) != 0) {
        fprintf(stderr, "Mutex baslatilamadi.\n");
        return EXIT_FAILURE;
    }

    if (sem_init(&empty_slots, 0, BUFFER_SIZE) != 0) {
        perror("Bos yer semaphore baslatma hatasi");
        pthread_mutex_destroy(&buffer_mutex);
        return EXIT_FAILURE;
    }

    if (sem_init(&full_slots, 0, 0) != 0) {
        perror("Dolu yer semaphore baslatma hatasi");
        sem_destroy(&empty_slots);
        pthread_mutex_destroy(&buffer_mutex);
        return EXIT_FAILURE;
    }

    printf("============================================\n");
    printf(" URETICI - TUKETICI SENKRONIZASYON SIMULASYONU\n");
    printf("============================================\n");
    printf("Tampon kapasitesi : %d\n", BUFFER_SIZE);
    printf("Toplam urun       : %d\n\n", TOTAL_ITEMS);

    if (pthread_create(&producer_thread, NULL, producer, NULL) != 0) {
        fprintf(stderr, "Uretici thread olusturulamadi.\n");
        sem_destroy(&full_slots);
        sem_destroy(&empty_slots);
        pthread_mutex_destroy(&buffer_mutex);
        return EXIT_FAILURE;
    }

    if (pthread_create(&consumer_thread, NULL, consumer, NULL) != 0) {
        fprintf(stderr, "Tuketici thread olusturulamadi.\n");
        pthread_join(producer_thread, NULL);
        sem_destroy(&full_slots);
        sem_destroy(&empty_slots);
        pthread_mutex_destroy(&buffer_mutex);
        return EXIT_FAILURE;
    }

    /* Ana thread, iki thread'in de bitmesini bekler. */
    pthread_join(producer_thread, NULL);
    pthread_join(consumer_thread, NULL);

    printf("\n=============== SONUCLAR ===============\n");
    printf("Toplam uretilen urun : %d\n", produced_count);
    printf("Toplam tuketilen urun: %d\n", consumed_count);
    printf("Tampon kapasitesi    : %d\n", BUFFER_SIZE);

    if (produced_count == TOTAL_ITEMS &&
        consumed_count == TOTAL_ITEMS) {
        printf("Durum                : Basarili\n");
    } else {
        printf("Durum                : Kontrol gerekli\n");
    }

    /* Kullanilan senkronizasyon kaynaklarini serbest birak. */
    sem_destroy(&full_slots);
    sem_destroy(&empty_slots);
    pthread_mutex_destroy(&buffer_mutex);

    return EXIT_SUCCESS;
}
