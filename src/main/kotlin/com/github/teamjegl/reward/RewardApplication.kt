package com.github.teamjegl.reward

import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.SpringBootApplication

@SpringBootApplication
class RewardApplication

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    SpringApplication(RewardApplication::class.java).run(*args)
}
